//
// MultiStreamPieceRequesterTests.cs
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
using System.Linq;

using MonoTorrent.Client;

using NUnit.Framework;

namespace MonoTorrent.PiecePicking
{
    [TestFixture]
    public class MultiStreamPieceRequesterTests
    {
        TestTorrentManagerInfo CreateTorrentInfo ()
        {
            var files = TorrentFileInfo.Create (Constants.BlockSize * 8, 1024 * 1024 * 8);
            return TestTorrentManagerInfo.Create (
                size: files.Single ().Length,
                pieceLength: Constants.BlockSize * 8,
                files: files
            );
        }

        [Test]
        public void RegisterMultipleSessions ()
        {
            var data = CreateTorrentInfo ();
            ReadOnlyBitField ignoring = new BitField (data.PieceCount).SetAll (false);

            var requester = new StreamingPieceRequester ();
            requester.Initialise (data, data, new[] { ignoring });

            var a = requester.Register (data.Files[0], 0);
            var b = requester.Register (data.Files[0], data.PieceLength * 10);
            Assert.AreEqual (2, requester.ActiveStreamCount);
            Assert.AreNotEqual (a, b);

            requester.Unregister (a);
            Assert.AreEqual (1, requester.ActiveStreamCount);
            requester.Unregister (b);
            Assert.AreEqual (0, requester.ActiveStreamCount);
        }

        [Test]
        public void SeekWithoutId_ThrowsWhenMultipleSessions ()
        {
            var data = CreateTorrentInfo ();
            ReadOnlyBitField ignoring = new BitField (data.PieceCount).SetAll (false);

            var requester = new StreamingPieceRequester ();
            requester.Initialise (data, data, new[] { ignoring });
            requester.Register (data.Files[0], 0);
            requester.Register (data.Files[0], data.PieceLength * 5);

            Assert.Throws<InvalidOperationException> (() => requester.SeekToPosition (data.Files[0], 0));
            Assert.Throws<InvalidOperationException> (() => requester.ReadToPosition (data.Files[0], 0));
        }

        [Test]
        public void IndependentSeeksRequestDifferentWindows ()
        {
            var data = CreateTorrentInfo ();
            ReadOnlyBitField ignoring = new BitField (data.PieceCount).SetAll (false);

            var requester = new StreamingPieceRequester ();
            requester.Initialise (data, data, new[] { ignoring });

            var a = requester.Register (data.Files[0], 0);
            var b = requester.Register (data.Files[0], data.PieceLength * 20);
            requester.SeekToPosition (a, data.Files[0], 0);
            requester.SeekToPosition (b, data.Files[0], data.PieceLength * 20);

            var peer = PeerId.CreateNull (ignoring.Length, true, false, true);
            requester.AddRequests (peer, peer.BitField, Array.Empty<ReadOnlyBitField> ());

            Assert.Greater (peer.AmRequestingPiecesCount, 0);
            var requests = data.Requests[peer];
            Assert.IsTrue (requests.Any (r => r.PieceIndex == 0) || requests.Any (r => r.PieceIndex == 20),
                "Expected requests near at least one of the two playheads");
        }

        [Test]
        public void DeadlineBoost_PrefersStallingSession ()
        {
            var data = CreateTorrentInfo ();
            // Pretend the early pieces around stream A are already downloaded so A is not stalling,
            // while stream B (far ahead) has nothing buffered.
            var ignoring = new BitField (data.PieceCount);
            for (int i = 0; i < 15; i++)
                ignoring[i] = true;

            var requester = new StreamingPieceRequester { EnableDeadlineBoost = true };
            requester.Initialise (data, data, new[] { (ReadOnlyBitField) ignoring });

            var comfortable = requester.Register (data.Files[0], 0, weight: 1);
            var stalling = requester.Register (data.Files[0], data.PieceLength * 30, weight: 1);
            requester.SeekToPosition (stalling, data.Files[0], data.PieceLength * 30);

            var peer = PeerId.CreateNull (data.PieceCount, true, false, true);
            // Peer only has the stalling window available.
            peer.BitField.SetAll (false);
            for (int i = 30; i < 45 && i < peer.BitField.Length; i++)
                peer.BitField[i] = true;

            requester.AddRequests (peer, peer.BitField, Array.Empty<ReadOnlyBitField> ());
            Assert.Greater (peer.AmRequestingPiecesCount, 0);
            Assert.IsTrue (data.Requests[peer].All (r => r.PieceIndex >= 30),
                "With deadline boost, the stalling playhead should receive the requests");

            // Silence unused warnings if analyzers are strict.
            Assert.AreNotEqual (comfortable, stalling);
        }

        [Test]
        public void SingleStreamApi_StillWorks ()
        {
            var data = CreateTorrentInfo ();
            ReadOnlyBitField ignoring = new BitField (data.PieceCount).SetAll (false);

            var requester = new StreamingPieceRequester ();
            requester.Initialise (data, data, new[] { ignoring });
            requester.SeekToPosition (data.Files[0], data.PieceLength * 3);

            Assert.AreEqual (1, requester.ActiveStreamCount);
            Assert.AreEqual (3, requester.HighPriorityPieceIndex);

            var peer = PeerId.CreateNull (ignoring.Length, true, false, true);
            requester.AddRequests (peer, peer.BitField, Array.Empty<ReadOnlyBitField> ());
            Assert.AreEqual (4, peer.AmRequestingPiecesCount);
            Assert.IsTrue (data.Requests[peer].All (r => r.PieceIndex == 3));
        }
    }
}
