//
// StreamingPieceRequester.cs
//
// Authors:
//   Alan McGovern alan.mcgovern@gmail.com
//
// Copyright (C) 2021 Alan McGovern
//
// Permission is hereby granted, free of charge, to any person obtaining
// a copy of this software and associated documentation files (the
// "Software"), to deal in the Software without restriction, including
// without limitation the rights to use, copy, modify, merge, publish,
// distribute, sublicense, and/or sell copies of the Software, and to
// permit persons to whom the Software is furnished to do so, subject to
// the following conditions:
// 
// The above copyright notice and this permission notice shall be
// included in all copies or substantial portions of the Software.
// 
// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND,
// EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF
// MERCHANTABILITY, FITNESS FOR A PARTICULAR PURPOSE AND
// NONINFRINGEMENT. IN NO EVENT SHALL THE AUTHORS OR COPYRIGHT HOLDERS BE
// LIABLE FOR ANY CLAIM, DAMAGES OR OTHER LIABILITY, WHETHER IN AN ACTION
// OF CONTRACT, TORT OR OTHERWISE, ARISING FROM, OUT OF OR IN CONNECTION
// WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE SOFTWARE.
//


using System;
using System.Collections.Generic;
using System.Linq;

namespace MonoTorrent.PiecePicking
{
    /// <summary>
    /// Schedules piece requests for one or more concurrent streaming sessions using a
    /// deadline-aware weighted round-robin over piece budgets. A session may finish its
    /// current piece plus at most one new piece per scheduling turn. Request cancellation
    /// (preemption) only occurs when a session is about to stall and no other session's
    /// window still needs the cancelled piece.
    /// </summary>
    public class StreamingPieceRequester : IMultiStreamPieceRequester
    {
        sealed class StreamSession
        {
            public StreamSessionId Id;
            public ITorrentManagerFile File = null!;
            public int PlayheadPiece;
            public int UrgentStart;
            public int UrgentEnd;
            public int PrefetchEnd;
            public double Weight = 1.0;
            public bool JustSeeked;
            public bool IsStalling;
            public int BufferedUrgentPieces;
            public int PiecesStartedThisTurn;
            public int? CurrentPiece;
        }

        readonly object locker = new object ();
        readonly Dictionary<int, StreamSession> sessions = new Dictionary<int, StreamSession> ();
        readonly List<StreamSession> scheduleOrder = new List<StreamSession> ();
        int nextSessionId = 1;
        int scheduleCursor;
        int[] coverageCounts = Array.Empty<int> ();
        bool refreshAfterSeeking;

        IMessageEnqueuer? Enqueuer { get; set; }
        IPieceRequesterData? TorrentData { get; set; }
        IReadOnlyList<ReadOnlyBitField>? IgnoringBitfields { get; set; }

        public bool InEndgameMode => false;

        /// <summary>
        /// When true, sessions with fewer than two buffered urgent pieces (or that just seeked)
        /// jump to the front of the scheduling queue. When false, plain weighted round-robin is used.
        /// </summary>
        public bool EnableDeadlineBoost { get; set; } = true;

        IPiecePicker? UrgentPicker { get; set; }
        IPiecePicker? LowPriorityPicker { get; set; }

        /// <summary>
        /// Playhead piece of the sole registered session. When no sessions exist this is 0.
        /// When more than one session exists this reflects the highest-urgency session.
        /// </summary>
        public int HighPriorityPieceIndex {
            get {
                lock (locker) {
                    if (sessions.Count == 0)
                        return 0;
                    if (sessions.Count == 1)
                        return sessions.Values.First ().PlayheadPiece;
                    return GetHighestUrgencySession ()!.PlayheadPiece;
                }
            }
        }

        /// <summary>
        /// The number of pieces kept buffered ahead of each stream playhead.
        /// </summary>
        internal int HighPriorityCount { get; set; } = 15;

        internal int LowPriorityCount => HighPriorityCount * 2;

        public int ActiveStreamCount {
            get { lock (locker) return sessions.Count; }
        }

        BitField Temp { get; set; } = new BitField (1);

        public void Initialise (IPieceRequesterData torrentData, IMessageEnqueuer enqueuer, ReadOnlySpan<ReadOnlyBitField> ignoringBitfields)
        {
            TorrentData = torrentData;
            Enqueuer = enqueuer;
            IgnoringBitfields = ignoringBitfields.ToArray ();
            Temp = new BitField (TorrentData.PieceCount);
            coverageCounts = new int[TorrentData.PieceCount];

            var standardPicker = new StandardPicker ();

            // Urgent picks ignore file priority and stay within the stream window.
            UrgentPicker = IgnoringPicker.Wrap (standardPicker, IgnoringBitfields);

            LowPriorityPicker = new RandomisedPicker (standardPicker);
            LowPriorityPicker = new RarestFirstPicker (LowPriorityPicker);
            LowPriorityPicker = new PriorityPicker (LowPriorityPicker);
            LowPriorityPicker = IgnoringPicker.Wrap (LowPriorityPicker, IgnoringBitfields);

            LowPriorityPicker.Initialise (torrentData);
            UrgentPicker.Initialise (torrentData);
        }

        public StreamSessionId Register (ITorrentManagerFile file, long position, double weight = 1.0)
        {
            if (file == null)
                throw new ArgumentNullException (nameof (file));
            if (weight <= 0)
                throw new ArgumentOutOfRangeException (nameof (weight), "Weight must be greater than zero.");
            if (TorrentData is null)
                throw new InvalidOperationException ("The requester has not been initialised.");

            lock (locker) {
                var id = new StreamSessionId (nextSessionId++);
                var session = new StreamSession {
                    Id = id,
                    File = file,
                    Weight = weight,
                };
                UpdatePlayhead (session, file, position, seeked: true);
                sessions[id.Value] = session;
                scheduleOrder.Add (session);
                return id;
            }
        }

        public void Unregister (StreamSessionId id)
        {
            lock (locker) {
                if (!sessions.TryGetValue (id.Value, out var session))
                    return;

                AdjustCoverage (session, -1);
                sessions.Remove (id.Value);
                scheduleOrder.Remove (session);
                if (scheduleCursor >= scheduleOrder.Count)
                    scheduleCursor = 0;
            }
        }

        public void SeekToPosition (StreamSessionId id, ITorrentManagerFile file, long position)
        {
            if (file == null)
                throw new ArgumentNullException (nameof (file));

            lock (locker) {
                if (!sessions.TryGetValue (id.Value, out var session))
                    throw new ArgumentException ("Unknown stream session.", nameof (id));

                int oldPlayhead = session.PlayheadPiece;
                UpdatePlayhead (session, file, position, seeked: true);
                refreshAfterSeeking |= oldPlayhead != session.PlayheadPiece;
            }
        }

        public void ReadToPosition (StreamSessionId id, ITorrentManagerFile file, long position)
        {
            if (file == null)
                throw new ArgumentNullException (nameof (file));

            lock (locker) {
                if (!sessions.TryGetValue (id.Value, out var session))
                    throw new ArgumentException ("Unknown stream session.", nameof (id));

                UpdatePlayhead (session, file, position, seeked: false);
            }
        }

        /// <inheritdoc cref="IStreamingPieceRequester.SeekToPosition"/>
        public void SeekToPosition (ITorrentManagerFile file, long position)
        {
            lock (locker) {
                var session = GetSoleSessionOrThrow ();
                if (session == null) {
                    // Implicit registration for callers that use the single-stream API directly.
                    UnlockRegister (file, position, 1.0);
                    return;
                }
                int oldPlayhead = session.PlayheadPiece;
                UpdatePlayhead (session, file, position, seeked: true);
                refreshAfterSeeking |= oldPlayhead != session.PlayheadPiece;
            }
        }

        /// <inheritdoc cref="IStreamingPieceRequester.ReadToPosition"/>
        public void ReadToPosition (ITorrentManagerFile file, long position)
        {
            lock (locker) {
                var session = GetSoleSessionOrThrow ();
                if (session == null) {
                    UnlockRegister (file, position, 1.0);
                    return;
                }
                UpdatePlayhead (session, file, position, seeked: false);
            }
        }

        StreamSession? GetSoleSessionOrThrow ()
        {
            if (sessions.Count > 1)
                throw new InvalidOperationException ("SeekToPosition/ReadToPosition without a session id can only be used when a single stream is registered. Use the StreamSessionId overloads when multiple streams are active.");
            if (sessions.Count == 1)
                return sessions.Values.First ();
            return null;
        }

        StreamSessionId UnlockRegister (ITorrentManagerFile file, long position, double weight)
        {
            var id = new StreamSessionId (nextSessionId++);
            var session = new StreamSession {
                Id = id,
                File = file,
                Weight = weight,
            };
            UpdatePlayhead (session, file, position, seeked: true);
            sessions[id.Value] = session;
            scheduleOrder.Add (session);
            return id;
        }

        void UpdatePlayhead (StreamSession session, ITorrentManagerFile file, long position, bool seeked)
        {
            if (TorrentData is null)
                return;

            AdjustCoverage (session, -1);

            session.File = file;
            if (position >= file.Length)
                session.PlayheadPiece = file.EndPieceIndex;
            else
                session.PlayheadPiece = TorrentData.ByteOffsetToPieceIndex (position + file.OffsetInTorrent);

            session.UrgentStart = session.PlayheadPiece;
            session.UrgentEnd = Math.Min (TorrentData.PieceCount - 1, session.PlayheadPiece + HighPriorityCount - 1);
            session.PrefetchEnd = Math.Min (TorrentData.PieceCount - 1, session.PlayheadPiece + LowPriorityCount - 1);
            session.JustSeeked = seeked;
            session.CurrentPiece = null;
            session.PiecesStartedThisTurn = 0;

            AdjustCoverage (session, +1);
            UpdateStallState (session);
        }

        void AdjustCoverage (StreamSession session, int delta)
        {
            if (coverageCounts.Length == 0)
                return;

            for (int i = session.UrgentStart; i <= session.PrefetchEnd && i < coverageCounts.Length; i++)
                coverageCounts[i] = Math.Max (0, coverageCounts[i] + delta);
        }

        void UpdateStallState (StreamSession session)
        {
            var bitfield = GenerateAlreadyHaves ();
            int buffered = 0;
            for (int i = session.UrgentStart; i <= session.UrgentEnd; i++) {
                if (bitfield[i])
                    buffered++;
            }
            session.BufferedUrgentPieces = buffered;
            // About to stall when fewer than two urgent pieces are buffered, or after a seek.
            session.IsStalling = session.JustSeeked || buffered < 2;
        }

        StreamSession? GetHighestUrgencySession ()
        {
            StreamSession? best = null;
            foreach (var session in sessions.Values) {
                UpdateStallState (session);
                if (best == null
                    || (session.IsStalling && !best.IsStalling)
                    || (session.IsStalling == best.IsStalling && session.Weight > best.Weight)
                    || (session.IsStalling == best.IsStalling && session.Weight == best.Weight && session.BufferedUrgentPieces < best.BufferedUrgentPieces))
                    best = session;
            }
            return best;
        }

        ReadOnlyBitField[] otherAvailableCache = Array.Empty<ReadOnlyBitField> ();
        public void AddRequests (ReadOnlySpan<(IRequester Peer, ReadOnlyBitField Available)> peers)
        {
            if (TorrentData is null || Enqueuer == null)
                return;

            lock (locker) {
                if (sessions.Count == 0)
                    return;

                foreach (var session in sessions.Values) {
                    UpdateStallState (session);
                    session.PiecesStartedThisTurn = 0;
                }

                var allPeers = peers
                    .ToArray ()
                    .OrderBy (t => -t.Peer.DownloadSpeed)
                    .ToArray ();

                if (refreshAfterSeeking || sessions.Values.Any (s => s.JustSeeked && s.IsStalling)) {
                    refreshAfterSeeking = false;
                    MaybePreempt (allPeers);
                }

                foreach (var session in sessions.Values)
                    session.JustSeeked = false;

                if (otherAvailableCache.Length < peers.Length)
                    otherAvailableCache = new ReadOnlyBitField[peers.Length];
                var otherAvailable = otherAvailableCache.AsSpan (0, peers.Length);
                for (int i = 0; i < otherAvailable.Length; i++)
                    otherAvailable[i] = peers[i].Available;

                var fastestPeers = allPeers
                    .Where (t => t.Peer.DownloadSpeed > 50 * 1024)
                    .ToArray ();

                // Serve stalling / recently-seeked sessions first when deadline boost is enabled.
                var orderedSessions = OrderSessionsForScheduling ();

                foreach (var supportsFastPeer in new[] { true, false }) {
                    for (int i = 0; i < 4; i++) {
                        foreach (var session in orderedSessions) {
                            foreach (var peer in fastestPeers.Where (p => p.Peer.SupportsFastPeer == supportsFastPeer)) {
                                AddRequestsForSession (session, peer.Peer, peer.Available, otherAvailable, preferredMaxRequests: (i + 1) * 2, prioritiseUrgent: true);
                            }
                        }
                    }
                }

                foreach (var peer in peers) {
                    foreach (var session in orderedSessions)
                        AddRequestsForSession (session, peer.Peer, peer.Available, otherAvailable, preferredMaxRequests: 3, prioritiseUrgent: true);
                    // Background rarest-first for the remainder of the torrent.
                    AddBackgroundRequests (peer.Peer, peer.Available, otherAvailable);
                }
            }
        }

        List<StreamSession> OrderSessionsForScheduling ()
        {
            if (scheduleOrder.Count == 0)
                return new List<StreamSession> ();

            var result = new List<StreamSession> (scheduleOrder.Count);

            if (EnableDeadlineBoost) {
                var stalling = scheduleOrder.Where (s => s.IsStalling).OrderByDescending (s => s.Weight).ToList ();
                var rest = scheduleOrder.Where (s => !s.IsStalling).ToList ();
                // Weighted round-robin within each urgency band, starting from scheduleCursor.
                result.AddRange (stalling);
                result.AddRange (RotateByWeight (rest));
            } else {
                result.AddRange (RotateByWeight (scheduleOrder.ToList ()));
            }

            if (scheduleOrder.Count > 0)
                scheduleCursor = (scheduleCursor + 1) % scheduleOrder.Count;

            return result;
        }

        List<StreamSession> RotateByWeight (List<StreamSession> source)
        {
            if (source.Count == 0)
                return source;

            // Expand by weight (rounded up) then rotate from cursor for fairness.
            var expanded = new List<StreamSession> ();
            foreach (var session in source.OrderByDescending (s => s.Weight)) {
                int slots = Math.Max (1, (int) Math.Ceiling (session.Weight));
                for (int i = 0; i < slots; i++)
                    expanded.Add (session);
            }

            if (expanded.Count == 0)
                return source;

            int start = scheduleCursor % expanded.Count;
            var rotated = new List<StreamSession> (expanded.Count);
            for (int i = 0; i < expanded.Count; i++)
                rotated.Add (expanded[(start + i) % expanded.Count]);

            // Deduplicate while preserving order for the actual request pass.
            var seen = new HashSet<int> ();
            var unique = new List<StreamSession> ();
            foreach (var s in rotated) {
                if (seen.Add (s.Id.Value))
                    unique.Add (s);
            }
            return unique;
        }

        void MaybePreempt (IReadOnlyList<(IRequester Peer, ReadOnlyBitField Available)> allPeers)
        {
            if (TorrentData is null)
                return;

            var bitfield = GenerateAlreadyHaves ();
            var stalling = sessions.Values.Where (s => s.IsStalling).ToList ();
            if (stalling.Count == 0)
                return;

            // Build the union of pieces still needed by any non-preempting session's window.
            // A block is cancelled only when coverage drops to sessions that are stalling/seeked.
            foreach (var peer in allPeers.Where (p => p.Peer.CanCancelRequests)) {
                for (int piece = 0; piece < TorrentData.PieceCount; piece++) {
                    if (bitfield[piece])
                        continue;

                    bool neededByStable = false;
                    bool neededByStalling = false;
                    foreach (var session in sessions.Values) {
                        if (piece < session.UrgentStart || piece > session.PrefetchEnd)
                            continue;
                        if (session.IsStalling)
                            neededByStalling = true;
                        else
                            neededByStable = true;
                    }

                    // Cancel pieces that are outside every stalling session's urgent window and
                    // not covered by a stable session's prefetch window.
                    if (!neededByStable && !neededByStalling) {
                        CancelRequests (peer.Peer, piece, piece);
                    } else if (!neededByStable && neededByStalling) {
                        // Keep stalling windows; cancel only if this piece is outside all urgent
                        // windows of stalling sessions (i.e. only in someone's prefetch).
                        bool inAnyUrgent = stalling.Any (s => piece >= s.UrgentStart && piece <= s.UrgentEnd);
                        if (!inAnyUrgent && coverageCounts[piece] <= stalling.Count)
                            CancelRequests (peer.Peer, piece, piece);
                    }
                }
            }

            // Additionally cancel everything before the earliest stalling urgent start / after
            // the latest stalling prefetch when no stable session needs it.
            foreach (var session in stalling) {
                foreach (var peer in allPeers.Where (p => p.Peer.CanCancelRequests)) {
                    if (session.UrgentStart > 0)
                        CancelUncoveredRange (peer.Peer, 0, session.UrgentStart - 1);
                    if (session.UrgentEnd + 1 < TorrentData.PieceCount)
                        CancelUncoveredRange (peer.Peer, session.UrgentEnd + 1, TorrentData.PieceCount - 1);
                }
            }
        }

        void CancelUncoveredRange (IRequester peer, int start, int end)
        {
            for (int piece = start; piece <= end; piece++) {
                if (coverageCounts[piece] == 0)
                    CancelRequests (peer, piece, piece);
            }
        }

        public void AddRequests (IRequester peer, ReadOnlyBitField available, ReadOnlySpan<ReadOnlyBitField> allPeers)
        {
            if (TorrentData is null)
                return;

            lock (locker) {
                if (sessions.Count == 0)
                    return;

                foreach (var session in sessions.Values)
                    UpdateStallState (session);

                foreach (var session in OrderSessionsForScheduling ())
                    AddRequestsForSession (session, peer, available, allPeers, preferredMaxRequests: 4, prioritiseUrgent: true);

                AddBackgroundRequests (peer, available, allPeers);
            }
        }

        void AddRequestsForSession (StreamSession session, IRequester peer, ReadOnlyBitField available, ReadOnlySpan<ReadOnlyBitField> allPeers, int preferredMaxRequests, bool prioritiseUrgent)
        {
            if (!peer.CanRequestMorePieces || TorrentData == null || Enqueuer == null)
                return;

            // Budget: finish current piece + at most one new piece per turn.
            int pieceBudgetRemaining = 1 - session.PiecesStartedThisTurn;
            if (session.CurrentPiece != null)
                pieceBudgetRemaining = Math.Max (pieceBudgetRemaining, 0) + 1; // allow finishing current

            int maxTotalRequests = Math.Min (preferredMaxRequests, peer.MaxPendingRequests);

            if (!peer.IsChoking) {
                while (peer.CanRequestMorePieces && peer.AmRequestingPiecesCount < maxTotalRequests) {
                    if (LowPriorityPicker!.ContinueAnyExistingRequest (peer, available, session.UrgentStart, session.PrefetchEnd, 2, out PieceSegment request)) {
                        Enqueuer.EnqueueRequest (peer, request);
                        TrackPieceStart (session, request.PieceIndex);
                    } else {
                        break;
                    }
                }
            }

            if (peer.SupportsFastPeer && peer.IsChoking) {
                while (peer.CanRequestMorePieces && peer.AmRequestingPiecesCount < maxTotalRequests) {
                    if (LowPriorityPicker!.ContinueExistingRequest (peer, session.UrgentStart, session.PrefetchEnd, out PieceSegment segment)) {
                        Enqueuer.EnqueueRequest (peer, segment);
                        TrackPieceStart (session, segment.PieceIndex);
                    } else {
                        break;
                    }
                }
            }

            if (!peer.IsChoking || (peer.SupportsFastPeer && peer.IsAllowedFastPieces.Count > 0)) {
                ReadOnlyBitField filtered = default;
                while (peer.CanRequestMorePieces && peer.AmRequestingPiecesCount < maxTotalRequests && session.PiecesStartedThisTurn <= 1) {
                    if (filtered.Length == 0)
                        filtered = GenerateAlreadyHaves ().Not ().And (available);

                    Span<PieceSegment> buffer = stackalloc PieceSegment[Math.Min (4, maxTotalRequests - peer.AmRequestingPiecesCount)];
                    int requested = PriorityPick (session, peer, filtered, allPeers, session.UrgentStart, prioritiseUrgent ? session.UrgentEnd : session.PrefetchEnd, buffer);
                    if (requested > 0) {
                        Enqueuer.EnqueueRequests (peer, buffer.Slice (0, requested));
                        for (int i = 0; i < requested; i++)
                            TrackPieceStart (session, buffer[i].PieceIndex);
                    } else {
                        break;
                    }
                }
            }
        }

        void TrackPieceStart (StreamSession session, int pieceIndex)
        {
            if (session.CurrentPiece != pieceIndex) {
                if (session.CurrentPiece != null)
                    session.PiecesStartedThisTurn++;
                session.CurrentPiece = pieceIndex;
            }
        }

        void AddBackgroundRequests (IRequester peer, ReadOnlyBitField available, ReadOnlySpan<ReadOnlyBitField> allPeers)
        {
            if (TorrentData is null || Enqueuer == null || !peer.CanRequestMorePieces)
                return;
            if (peer.IsChoking && !(peer.SupportsFastPeer && peer.IsAllowedFastPieces.Count > 0))
                return;
            if (peer.AmRequestingPiecesCount >= 2)
                return;

            ReadOnlyBitField filtered = GenerateAlreadyHaves ().Not ().And (available);
            Span<PieceSegment> buffer = stackalloc PieceSegment[2 - peer.AmRequestingPiecesCount];
            int requested = LowPriorityPicker!.PickPiece (peer, filtered, allPeers, 0, TorrentData.PieceCount - 1, buffer);
            if (requested > 0)
                Enqueuer.EnqueueRequests (peer, buffer.Slice (0, requested));
        }

        BitField GenerateAlreadyHaves ()
        {
            Temp.From (IgnoringBitfields![0]);
            for (int i = 1; i < IgnoringBitfields.Count; i++)
                Temp.Or (IgnoringBitfields[i]);
            return Temp;
        }

        int PriorityPick (StreamSession session, IRequester peer, ReadOnlyBitField available, ReadOnlySpan<ReadOnlyBitField> otherPeers, int startIndex, int endIndex, Span<PieceSegment> requests)
        {
            int requestCount;

            var start = session.UrgentStart;
            var end = Math.Min (endIndex, session.UrgentEnd);

            for (int prioritised = start; prioritised <= start + 1 && prioritised <= end; prioritised++) {
                if (available[prioritised]) {
                    if ((requestCount = UrgentPicker!.PickPiece (peer, available, otherPeers, prioritised, prioritised, requests)) > 0)
                        return requestCount;
                    if (UrgentPicker.ContinueAnyExistingRequest (peer, available, prioritised, prioritised, 3, out requests[0]))
                        return 1;
                }
            }

            if ((requestCount = UrgentPicker!.PickPiece (peer, available, otherPeers, start, end, requests)) > 0)
                return requestCount;

            var lowPriorityEndIndex = Math.Min (session.PrefetchEnd, endIndex);
            if ((requestCount = LowPriorityPicker!.PickPiece (peer, available, otherPeers, session.UrgentStart, lowPriorityEndIndex, requests)) > 0)
                return requestCount;

            if (peer.AmRequestingPiecesCount < 2)
                return LowPriorityPicker.PickPiece (peer, available, otherPeers, startIndex, endIndex, requests);

            return 0;
        }

        public bool ValidatePiece (IRequester peer, PieceSegment blockInfo, out bool pieceComplete, HashSet<IRequester> peersInvolved)
            => UrgentPicker!.ValidatePiece (peer, blockInfo, out pieceComplete, peersInvolved);

        public bool IsInteresting (IRequester peer, ReadOnlyBitField bitfield)
            => UrgentPicker!.IsInteresting (peer, bitfield);

        PieceSegment[] CancellationsCache = Array.Empty<PieceSegment> ();
        public void CancelRequests (IRequester peer, int startIndex, int endIndex)
        {
            if (UrgentPicker is null || Enqueuer is null)
                return;

            if (CancellationsCache.Length < peer.AmRequestingPiecesCount)
                CancellationsCache = new PieceSegment[peer.AmRequestingPiecesCount];

            var cancellations = CancellationsCache.AsSpan (0, peer.AmRequestingPiecesCount);
            var cancelled = UrgentPicker.CancelRequests (peer, startIndex, endIndex, cancellations);
            Enqueuer.EnqueueCancellations (peer, cancellations.Slice (0, cancelled));
        }

        public void RequestRejected (IRequester peer, PieceSegment blockInfo)
            => UrgentPicker!.RequestRejected (peer, blockInfo);

        public int CurrentRequestCount ()
            => UrgentPicker!.CurrentRequestCount ();
    }
}
