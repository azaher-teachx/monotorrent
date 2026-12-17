//
// StreamProviderTests.cs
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

using MonoTorrent.BEncoding;
using MonoTorrent.Client;

using NUnit.Framework;

namespace MonoTorrent.Streaming
{
    [TestFixture]
    public class StreamProviderTests
    {
        ClientEngine Engine { get; set; }
        MagnetLink MagnetLink { get; set; }
        TestWriter PieceWriter { get; set; }
        BEncodedDictionary torrentInfo;
        Torrent Torrent { get; set; }

        [SetUp]
        public void Setup ()
        {
            PieceWriter = new TestWriter ();

            Engine = EngineHelpers.Create (EngineHelpers.CreateSettings (), EngineHelpers.Factories.WithPieceWriterCreator (t => PieceWriter));
            Torrent = TestRig.CreateMultiFileTorrent (new[] { new TorrentFile ("path", Constants.BlockSize * 1024, 0, 1024 / 8 - 1, 0, TorrentFileAttributes.None, 0) }, Constants.BlockSize * 8, out torrentInfo);
            MagnetLink = new MagnetLink (Torrent.InfoHashes, "MagnetDownload");
        }

        [TearDown]
        public async Task Teardown ()
        {
            await Engine.StopAllAsync ().WithTimeout ();
            Engine.Dispose ();
        }

        [Test]
        public async Task CreateStream ()
        {
            var manager = await Engine.AddStreamingAsync (Torrent, "test");
            await manager.LoadFastResumeAsync (new FastResume (manager.InfoHashes, new BitField (manager.Torrent.PieceCount ()).SetAll (true), new BitField (manager.Torrent.PieceCount ())));
            await PieceWriter.CreateAsync (manager.Files);

            await manager.StartAsync ();
            await manager.WaitForState (TorrentState.Seeding);

            using var stream = await manager.StreamProvider.CreateStreamAsync (manager.Files[0], prebuffer: false, CancellationToken.None);
            Assert.IsNotNull (stream);
            Assert.AreEqual (0, stream.Position);
            Assert.AreEqual (manager.Files[0].Length, stream.Length);
        }

        [Test]
        public async Task CreateStream_Prebuffer ()
        {
            var manager = await Engine.AddStreamingAsync (Torrent, "test");
            await manager.LoadFastResumeAsync (new FastResume (manager.InfoHashes, new BitField (manager.Torrent.PieceCount ()).SetAll (true), new BitField (manager.Torrent.PieceCount ())));
            await PieceWriter.CreateAsync (manager.Files);

            await manager.StartAsync ();
            await manager.WaitForState (TorrentState.Seeding);

            using var stream = await manager.StreamProvider.CreateStreamAsync (manager.Files[0], prebuffer: true, CancellationToken.None).WithTimeout ();
            Assert.IsNotNull (stream);
            Assert.AreEqual (0, stream.Position);
            Assert.AreEqual (manager.Files[0].Length, stream.Length);
        }

        [Test]
        public async Task ReadPastEndOfStream ()
        {
            var manager = await Engine.AddStreamingAsync (Torrent, "testDir");
            await manager.LoadFastResumeAsync (new FastResume (manager.InfoHashes, new BitField (manager.Torrent.PieceCount ()).SetAll (true), new BitField (manager.Torrent.PieceCount ())));
            await PieceWriter.CreateAsync (manager.Files);

            await manager.StartAsync ();
            await manager.WaitForState (TorrentState.Seeding);

            using var stream = await manager.StreamProvider.CreateStreamAsync (manager.Files[0], prebuffer: false, CancellationToken.None).WithTimeout ();
            stream.Seek (0, SeekOrigin.End);
            Assert.AreEqual (0, await stream.ReadAsync (new byte[1], 0, 1).WithTimeout ());

            stream.Seek (-1, SeekOrigin.End);
            Assert.AreEqual (1, await stream.ReadAsync (new byte[1], 0, 2).WithTimeout ());

        }

        [Test]
        public async Task ReadLastByte ()
        {
            var manager = await Engine.AddStreamingAsync (Torrent, "testDir");
            await manager.LoadFastResumeAsync (new FastResume (manager.InfoHashes, new BitField (manager.Torrent.PieceCount ()).SetAll (true), new BitField (manager.Torrent.PieceCount ())));
            await PieceWriter.CreateAsync (manager.Files);

            await manager.StartAsync ();
            await manager.WaitForState (TorrentState.Seeding);

            using var stream = await manager.StreamProvider.CreateStreamAsync (manager.Files[0], prebuffer: false, CancellationToken.None).WithTimeout ();
            stream.Seek (-1, SeekOrigin.End);
            Assert.AreEqual (1, await stream.ReadAsync (new byte[1], 0, 1).WithTimeout ());

            stream.Seek (-1, SeekOrigin.End);
            Assert.AreEqual (1, await stream.ReadAsync (new byte[5], 0, 5).WithTimeout ());
        }

        [Test]
        public async Task SeekBeforeStart ()
        {
            var manager = await Engine.AddStreamingAsync (Torrent, "testDir");
            await manager.LoadFastResumeAsync (new FastResume (manager.InfoHashes, new BitField (manager.Torrent.PieceCount ()).SetAll (true), new BitField (manager.Torrent.PieceCount ())));
            await PieceWriter.CreateAsync (manager.Files);

            await manager.StartAsync ();
            await manager.WaitForState (TorrentState.Seeding);

            using var stream = await manager.StreamProvider.CreateStreamAsync (manager.Files[0], prebuffer: false, CancellationToken.None).WithTimeout ();
            stream.Seek (-100, SeekOrigin.Begin);
            Assert.AreEqual (0, stream.Position);
        }

        [Test]
        public async Task SeekToMiddle ()
        {
            var manager = await Engine.AddStreamingAsync (Torrent, "testDir");
            await manager.LoadFastResumeAsync (new FastResume (manager.InfoHashes, new BitField (manager.Torrent.PieceCount ()).SetAll (true), new BitField (manager.Torrent.PieceCount ())));
            await PieceWriter.CreateAsync (manager.Files);

            await manager.StartAsync ();
            await manager.WaitForState (TorrentState.Seeding);

            using var stream = await manager.StreamProvider.CreateStreamAsync (manager.Files[0], prebuffer: false, CancellationToken.None);
            stream.Seek (12345, SeekOrigin.Begin);
        }

        [Test]
        public async Task SeekPastEnd ()
        {
            var manager = await Engine.AddStreamingAsync (Torrent, "testDir");
            await manager.LoadFastResumeAsync (new FastResume (manager.InfoHashes, new BitField (manager.Torrent.PieceCount ()).SetAll (true), new BitField (manager.Torrent.PieceCount ())));
            await PieceWriter.CreateAsync (manager.Files);

            await manager.StartAsync ();
            await manager.WaitForState (TorrentState.Seeding);

            using var stream = await manager.StreamProvider.CreateStreamAsync (manager.Files[0], prebuffer: false, CancellationToken.None).WithTimeout ();
            stream.Seek (stream.Length + 100, SeekOrigin.Begin);
            Assert.AreEqual (stream.Length, stream.Position);
        }

        [Test]
        public async Task CreateStreamBeforeStart ()
        {
            var manager = await Engine.AddStreamingAsync (Torrent, "testDir");
            await manager.LoadFastResumeAsync (new FastResume (manager.InfoHashes, new BitField (manager.Torrent.PieceCount ()).SetAll (true), new BitField (manager.Torrent.PieceCount ())));
            await PieceWriter.CreateAsync (manager.Files);

            Assert.ThrowsAsync<InvalidOperationException> (() => manager.StreamProvider.CreateHttpStreamAsync (manager.Files[0]));
        }

        [Test]
        public async Task CreateStreamTwice ()
        {
            var manager = await Engine.AddStreamingAsync (Torrent, "testDir");
            await manager.LoadFastResumeAsync (new FastResume (manager.InfoHashes, new BitField (manager.Torrent.PieceCount ()).SetAll (true), new BitField (manager.Torrent.PieceCount ())));
            await PieceWriter.CreateAsync (manager.Files);

            await manager.StartAsync ();
            await manager.WaitForState (TorrentState.Seeding);

            using var stream = await manager.StreamProvider.CreateStreamAsync (manager.Files[0], false, CancellationToken.None);
            Assert.ThrowsAsync<InvalidOperationException> (() => manager.StreamProvider.CreateStreamAsync (manager.Files[0], false, CancellationToken.None));
        }

        [Test]
        public async Task CreateMultipleStreams_WhenAllowed ()
        {
            var manager = await Engine.AddStreamingAsync (Torrent, "testDir", new TorrentSettings () with { MaximumConcurrentStreams = 0 });
            await manager.LoadFastResumeAsync (new FastResume (manager.InfoHashes, new BitField (manager.Torrent.PieceCount ()).SetAll (true), new BitField (manager.Torrent.PieceCount ())));
            await PieceWriter.CreateAsync (manager.Files);

            await manager.StartAsync ();
            await manager.WaitForState (TorrentState.Seeding);

            var s1 = await manager.StreamProvider.CreateStreamAsync (manager.Files[0], false, CancellationToken.None);
            var s2 = await manager.StreamProvider.CreateStreamAsync (manager.Files[0], false, CancellationToken.None);
            Assert.AreEqual (2, manager.StreamProvider.ActiveStreamCount);

            var buffer = new byte[16];
            s1.Seek (0, SeekOrigin.Begin);
            s2.Seek (manager.Files[0].Length / 2, SeekOrigin.Begin);
            Assert.AreEqual (16, await s1.ReadAsync (buffer, 0, buffer.Length).WithTimeout ());
            Assert.AreEqual (16, await s2.ReadAsync (buffer, 0, buffer.Length).WithTimeout ());
            Assert.AreNotEqual (s1.Position, s2.Position);

            s1.Dispose ();
            Assert.AreEqual (1, manager.StreamProvider.ActiveStreamCount);
            s2.Dispose ();
            Assert.AreEqual (0, manager.StreamProvider.ActiveStreamCount);
        }

        [Test]
        public async Task IndependentSeeks_DoNotClobberEachOther ()
        {
            var manager = await Engine.AddStreamingAsync (Torrent, "testDir", new TorrentSettings () with { MaximumConcurrentStreams = 0 });
            await manager.LoadFastResumeAsync (new FastResume (manager.InfoHashes, new BitField (manager.Torrent.PieceCount ()).SetAll (true), new BitField (manager.Torrent.PieceCount ())));
            await PieceWriter.CreateAsync (manager.Files);

            await manager.StartAsync ();
            await manager.WaitForState (TorrentState.Seeding);

            using var s1 = await manager.StreamProvider.CreateStreamAsync (manager.Files[0], false, CancellationToken.None);
            using var s2 = await manager.StreamProvider.CreateStreamAsync (manager.Files[0], false, CancellationToken.None);

            long p1 = 100;
            long p2 = manager.Files[0].Length / 3;
            s1.Seek (p1, SeekOrigin.Begin);
            s2.Seek (p2, SeekOrigin.Begin);
            Assert.AreEqual (p1, s1.Position);
            Assert.AreEqual (p2, s2.Position);

            var buf = new byte[8];
            await s2.ReadAsync (buf, 0, buf.Length).WithTimeout ();
            Assert.AreEqual (p1, s1.Position, "Reading from stream 2 must not move stream 1");
            Assert.AreEqual (p2 + buf.Length, s2.Position);
        }

        [Test]
        public async Task CreateStream_CancelAction ([Values (true, false)] bool preBuffer)
        {
            var manager = await Engine.AddStreamingAsync (Torrent, "testDir");
            await manager.LoadFastResumeAsync (new FastResume (manager.InfoHashes, new BitField (manager.Torrent.PieceCount ()).SetAll (true), new BitField (manager.Torrent.PieceCount ())));
            await PieceWriter.CreateAsync (manager.Files);

            await manager.StartAsync ();
            await manager.WaitForState (TorrentState.Seeding);

            CancellationTokenSource cts = new CancellationTokenSource ();
            cts.Cancel ();
            Assert.ThrowsAsync<OperationCanceledException> (() => manager.StreamProvider.CreateStreamAsync (manager.Files[0], preBuffer, cts.Token));

            // Can create a stream if the token is not cancelled.
            using var stream = await manager.StreamProvider.CreateStreamAsync (manager.Files[0], false, CancellationToken.None);
        }
    }
}
