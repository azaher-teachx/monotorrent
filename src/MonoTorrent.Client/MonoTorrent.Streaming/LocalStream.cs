//
// LocalStream.cs
//
// Authors:
//   Alan McGovern alan.mcgovern@gmail.com
//
// Copyright (C) 2020 Alan McGovern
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
using System.IO;
using System.Threading;
using System.Threading.Tasks;

using MonoTorrent.Client;
using MonoTorrent.PiecePicking;

namespace MonoTorrent.Streaming
{
    /// <summary>
    /// A seekable Stream which can be used to access a <see cref="TorrentFile"/> while it is downloading.
    /// If the stream seeks to a location which hasn't been downloaded yet, <see cref="Read(byte[], int, int)"/>
    /// will block until the data is available. <see cref="ReadAsync(byte[], int, int, CancellationToken)"/>
    /// will perform a non-blocking wait for the data.
    /// </summary>
    class LocalStream : Stream
    {
        long position;

        public override bool CanRead => true;

        public override bool CanSeek => true;

        public override bool CanWrite => false;

        internal bool Disposed { get; private set; }

        public override long Length => File.Length;

        public override long Position {
            get => position;
            set => Seek (value, SeekOrigin.Begin);
        }

        ITorrentManagerFile File { get; }

        TorrentManager Manager { get; }

        IStreamingPieceRequester Picker { get; }

        IMultiStreamPieceRequester? MultiStreamPicker { get; }

        internal StreamSessionId SessionId { get; }

        public LocalStream (TorrentManager manager, ITorrentManagerFile file, IStreamingPieceRequester picker)
            : this (manager, file, picker, picker as IMultiStreamPieceRequester, StreamSessionId.None)
        {
        }

        public LocalStream (TorrentManager manager, ITorrentManagerFile file, IStreamingPieceRequester picker, IMultiStreamPieceRequester? multiStreamPicker, StreamSessionId sessionId)
        {
            Manager = manager;
            File = file;
            Picker = picker;
            MultiStreamPicker = multiStreamPicker;
            SessionId = sessionId;
        }

        protected override void Dispose (bool disposing)
        {
            if (!Disposed) {
                Disposed = true;
                if (MultiStreamPicker != null && SessionId != StreamSessionId.None)
                    MultiStreamPicker.Unregister (SessionId);
                Manager.StreamProvider?.NotifyStreamDisposed (this);
            }
            base.Dispose (disposing);
        }

        public override void Flush ()
            => throw new NotSupportedException ();

        public override int Read (byte[] buffer, int offset, int count)
            => ReadAsync (buffer, offset, count, CancellationToken.None).GetAwaiter ().GetResult ();

        public override async Task<int> ReadAsync (byte[] buffer, int offset, int count, CancellationToken cancellationToken)
        {
            ThrowIfDisposed ();

            // The torrent is treated as one big block of data, so this is the offset at which the current file's data starts at.
            var torrentFileStartOffset = File.OffsetInTorrent;

            // Clamp things so we cannot overread.
            if (Position + count > Length)
                count = (int) (Length - Position);

            // We've reached the end of the file, so return 0 to indicate EOF.
            if (count == 0)
                return 0;

            // Take our current position into account when calculating the start/end pieces of the data we're reading.
            var startPiece = Manager.Torrent!.ByteOffsetToPieceIndex (torrentFileStartOffset + Position);
            var endPiece = Position + count == Length ? File.EndPieceIndex : Manager.Torrent!.ByteOffsetToPieceIndex (torrentFileStartOffset + Position + count);

            await WaitForPiecesAsync (startPiece, endPiece, cancellationToken).ConfigureAwait (false);
            ThrowIfDisposed ();
            cancellationToken.ThrowIfCancellationRequested ();

            // Flush any pending data for the pieces we are about to read. Streaming reads bypass the
            // write-only disk cache, so overlapping dirty blocks must still be flushed until a
            // dirty-block read path exists.
            await Manager.Engine!.DiskManager.FlushAsync (Manager, startPiece, endPiece);

            if (!await Manager.Engine.DiskManager.ReadAsync (File, Position, new Memory<byte> (buffer, offset, count)).ConfigureAwait (false))
                throw new InvalidOperationException ("Could not read the requested data from the torrent");
            ThrowIfDisposed ();

            position += count;
            NotifyReadToPosition (position);
            return count;
        }

        async Task WaitForPiecesAsync (int startPiece, int endPiece, CancellationToken cancellationToken)
        {
            while (Manager.State != TorrentState.Stopped && Manager.State != TorrentState.Error) {
                if (PiecesAvailable (startPiece, endPiece))
                    return;

                var tcs = new TaskCompletionSource<bool> (TaskCreationOptions.RunContinuationsAsynchronously);
                using var registration = cancellationToken.Register (() => tcs.TrySetCanceled (cancellationToken));

                void Handler (object? o, PieceHashedEventArgs e)
                {
                    if (e.HashPassed && e.PieceIndex >= startPiece && e.PieceIndex <= endPiece)
                        tcs.TrySetResult (true);
                    else if (PiecesAvailable (startPiece, endPiece))
                        tcs.TrySetResult (true);
                }

                Manager.PieceHashed += Handler;
                try {
                    // Re-check after subscribing to avoid missing a piece that completed
                    // between the first check and the handler registration.
                    if (PiecesAvailable (startPiece, endPiece))
                        return;

                    // Also wake periodically in case pieces became available without a hash event
                    // (e.g. fast resume already set the bitfield) or the manager stopped.
                    var delay = Task.Delay (1000, cancellationToken);
                    var completed = await Task.WhenAny (tcs.Task, delay).ConfigureAwait (false);
                    if (completed == tcs.Task)
                        await tcs.Task.ConfigureAwait (false);
                } finally {
                    Manager.PieceHashed -= Handler;
                }

                ThrowIfDisposed ();
            }
        }

        bool PiecesAvailable (int startPiece, int endPiece)
        {
            for (int i = startPiece; i <= endPiece; i++) {
                if (!Manager.Bitfield[i])
                    return false;
            }
            return true;
        }

        public override long Seek (long offset, SeekOrigin origin)
        {
            ThrowIfDisposed ();
            long newPosition;
            switch (origin) {
                case SeekOrigin.Begin:
                    newPosition = offset;
                    break;
                case SeekOrigin.Current:
                    newPosition = position + offset;
                    break;
                case SeekOrigin.End:
                    newPosition = Length + offset;
                    break;
                default:
                    throw new NotSupportedException ();
            }

            // Clamp it to within reasonable bounds.
            newPosition = Math.Max (0, newPosition);
            newPosition = Math.Min (newPosition, Length);

            if (newPosition != position) {
                position = newPosition;
                NotifySeekToPosition (newPosition);
            }
            return position;
        }

        void NotifySeekToPosition (long filePosition)
        {
            if (MultiStreamPicker != null && SessionId != StreamSessionId.None)
                MultiStreamPicker.SeekToPosition (SessionId, File, filePosition);
            else
                Picker.SeekToPosition (File, filePosition);
        }

        void NotifyReadToPosition (long filePosition)
        {
            if (MultiStreamPicker != null && SessionId != StreamSessionId.None)
                MultiStreamPicker.ReadToPosition (SessionId, File, filePosition);
            else
                Picker.ReadToPosition (File, filePosition);
        }

        public override void SetLength (long value)
            => throw new NotSupportedException ();

        public override void Write (byte[] buffer, int offset, int count)
            => throw new NotSupportedException ();

        void ThrowIfDisposed ()
        {
            if (Disposed)
                throw new ObjectDisposedException (nameof (LocalStream));
        }
    }
}
