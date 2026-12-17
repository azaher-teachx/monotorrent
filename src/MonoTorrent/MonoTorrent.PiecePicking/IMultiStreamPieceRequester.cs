//
// IMultiStreamPieceRequester.cs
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

namespace MonoTorrent.PiecePicking
{
    /// <summary>
    /// Identifies a registered streaming session within an <see cref="IMultiStreamPieceRequester"/>.
    /// </summary>
    public readonly struct StreamSessionId : IEquatable<StreamSessionId>
    {
        public static StreamSessionId None => default;

        readonly int value;

        public StreamSessionId (int value)
        {
            this.value = value;
        }

        public int Value => value;

        public bool Equals (StreamSessionId other)
            => value == other.value;

        public override bool Equals (object? obj)
            => obj is StreamSessionId other && Equals (other);

        public override int GetHashCode ()
            => value;

        public static bool operator == (StreamSessionId left, StreamSessionId right)
            => left.Equals (right);

        public static bool operator != (StreamSessionId left, StreamSessionId right)
            => !left.Equals (right);

        public override string ToString ()
            => value.ToString ();
    }

    /// <summary>
    /// Extends <see cref="IStreamingPieceRequester"/> with explicit multi-stream session
    /// registration. The inherited <see cref="IStreamingPieceRequester.SeekToPosition"/> and
    /// <see cref="IStreamingPieceRequester.ReadToPosition"/> methods update the sole registered
    /// session, and throw if more than one session exists.
    /// </summary>
    public interface IMultiStreamPieceRequester : IStreamingPieceRequester
    {
        /// <summary>
        /// When true, sessions that are about to stall jump to the front of the scheduling queue.
        /// When false, plain weighted round-robin is used.
        /// </summary>
        bool EnableDeadlineBoost { get; set; }

        /// <summary>
        /// The number of currently registered stream sessions.
        /// </summary>
        int ActiveStreamCount { get; }

        /// <summary>
        /// Registers a new stream session at the given file and byte offset within that file.
        /// </summary>
        /// <param name="file">The file being streamed.</param>
        /// <param name="position">The byte offset within the file.</param>
        /// <param name="weight">Relative scheduling weight. Must be greater than zero. Defaults to 1.</param>
        /// <returns>An identifier used for subsequent seek/advance/unregister calls.</returns>
        StreamSessionId Register (ITorrentManagerFile file, long position, double weight = 1.0);

        /// <summary>
        /// Removes a previously registered stream session.
        /// </summary>
        /// <param name="id">The session to remove.</param>
        void Unregister (StreamSessionId id);

        /// <summary>
        /// Updates the playhead for <paramref name="id"/> and marks the session as having seeked,
        /// so the next request cycle can preemptively cancel blocks outside the new window.
        /// </summary>
        void SeekToPosition (StreamSessionId id, ITorrentManagerFile file, long position);

        /// <summary>
        /// Advances the playhead for <paramref name="id"/> after sequential reading without
        /// cancelling outstanding requests.
        /// </summary>
        void ReadToPosition (StreamSessionId id, ITorrentManagerFile file, long position);
    }
}
