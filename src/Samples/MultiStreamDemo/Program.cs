using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.IO;
using System.Linq;
using System.Net;
using System.Threading;
using System.Threading.Tasks;

using MonoTorrent;
using MonoTorrent.Client;
using MonoTorrent.Connections.Peer;
using MonoTorrent.Connections.TrackerServer;
using MonoTorrent.PieceWriter;
using MonoTorrent.TrackerServer;

using ReusableTasks;

namespace MultiStreamDemo
{
    class Program
    {
        class FakePieceWriter : IPieceWriter
        {
            public bool IsSeeder { get; set; }
            public int OpenFiles => 0;
            public int MaximumOpenFiles => 10;
            public int PieceLength { get; set; } = Constants.BlockSize;
            public ITorrentInfo TorrentInfo { get; set; }

            readonly Dictionary<ITorrentManagerFile, BitField> Available = new Dictionary<ITorrentManagerFile, BitField> ();

            public ReusableTask CloseAsync (ITorrentManagerFile file) => default;
            public void Dispose () { }
            public ReusableTask<bool> ExistsAsync (ITorrentManagerFile file) => ReusableTask.FromResult (true);
            public ReusableTask FlushAsync (ITorrentManagerFile file) => default;
            public ReusableTask MoveAsync (ITorrentManagerFile file, string fullPath, bool overwrite) => default;

            public ReusableTask<int> ReadAsync (ITorrentManagerFile file, long offset, Memory<byte> buffer)
            {
                if (!Available.TryGetValue (file, out var bf)) {
                    if (IsSeeder)
                        Available[file] = bf = new BitField (file.BitField).SetAll (true);
                    else
                        return ReusableTask.FromResult (0);
                }

                int requestedBlock;
                if (TorrentInfo != null)
                    requestedBlock = TorrentInfo.ByteOffsetToPieceIndex (file.OffsetInTorrent + offset) - file.StartPieceIndex;
                else
                    requestedBlock = (int) ((file.OffsetInTorrent + offset) / PieceLength) - file.StartPieceIndex;

                if (bf[requestedBlock]) {
                    var span = buffer.Span;
                    for (int i = 0; i < span.Length; i++)
                        span[i] = (byte) ((offset + i) & 0xFF);
                    return ReusableTask.FromResult (buffer.Length);
                }
                return ReusableTask.FromResult (0);
            }

            public ReusableTask SetMaximumOpenFilesAsync (int maximumOpenFiles) => default;

            public ReusableTask WriteAsync (ITorrentManagerFile file, long offset, ReadOnlyMemory<byte> buffer)
            {
                if (!Available.TryGetValue (file, out var bf))
                    Available[file] = bf = new BitField (file.BitField);
                int writtenBlock;
                if (TorrentInfo != null)
                    writtenBlock = TorrentInfo.ByteOffsetToPieceIndex (file.OffsetInTorrent + offset) - file.StartPieceIndex;
                else
                    writtenBlock = (int) ((file.OffsetInTorrent + offset) / PieceLength) - file.StartPieceIndex;
                bf[writtenBlock] = true;
                return default;
            }

            public ReusableTask<long?> GetLengthAsync (ITorrentManagerFile file)
                => ReusableTask.FromResult<long?> (IsSeeder ? file.Length : 0);

            public ReusableTask<bool> SetLengthAsync (ITorrentManagerFile file, long length)
                => throw new NotImplementedException ();

            public ReusableTask<bool> CreateAsync (ITorrentManagerFile file, FileCreationOptions options)
                => throw new NotImplementedException ();
        }

        class CustomTorrentFileSource : ITorrentFileSource
        {
            public IEnumerable<FileMapping> Files { get; set; }
            public string TorrentName { get; set; }
        }

        static bool VerifyData (byte[] buffer, int count, long fileOffset)
        {
            for (int i = 0; i < count; i++) {
                if (buffer[i] != (byte) ((fileOffset + i) & 0xFF))
                    return false;
            }
            return true;
        }

        static async Task<(int bytesRead, bool dataOk)> SeekReadVerify (Stream stream, long position, byte[] buffer, int count)
        {
            stream.Seek (position, SeekOrigin.Begin);
            int n = await stream.ReadAsync (buffer, 0, count);
            if (n <= 0)
                return (n, false);
            return (n, VerifyData (buffer, n, position));
        }

        static async Task<int> Main (string[] args)
        {
            Console.WriteLine ("=== MonoTorrent Multi-Stream Demo ===");
            Console.WriteLine ();

            int passed = 0;
            int failed = 0;
            int total = 8;

            DirectoryInfo tempDir = null;
            TrackerServer tracker = null;
            ITrackerListener trackerListener = null;
            ClientEngine seederEngine = null;
            ClientEngine streamerEngine = null;

            try {
                tempDir = Directory.CreateDirectory (Path.Combine (Path.GetTempPath (), $"MultiStreamDemo-{Path.GetRandomFileName ()}"));
                var seederDir = tempDir.CreateSubdirectory ("Seeder");
                var streamerDir = tempDir.CreateSubdirectory ("Streamer");

                var seederWriter = new FakePieceWriter { IsSeeder = true };
                var streamerWriter = new FakePieceWriter { IsSeeder = true };

                (tracker, trackerListener, var trackerPort) = StartTracker ();

                seederEngine = CreateEngine (0, Factories.Default.WithPieceWriterCreator (t => seederWriter));
                streamerEngine = CreateEngine (0, Factories.Default.WithPieceWriterCreator (t => streamerWriter));

                var torrent = await CreateTorrent (seederWriter, trackerPort);
                seederWriter.TorrentInfo = torrent;
                streamerWriter.TorrentInfo = torrent;

                Console.WriteLine ($"Torrent: \"{torrent.Name}\" ({torrent.Files.Count} files, {torrent.PieceCount ()} pieces)");

                var seederManager = await StartSeeder (seederEngine, torrent, seederDir.FullName);
                var streamerManager = await StartStreamer (streamerEngine, torrent, streamerDir.FullName);

                var timeout = new CancellationTokenSource (TimeSpan.FromSeconds (30));
                while (streamerManager.State != TorrentState.Downloading && streamerManager.State != TorrentState.Seeding) {
                    timeout.Token.ThrowIfCancellationRequested ();
                    await Task.Delay (100);
                }
                Console.WriteLine ($"Streamer: {streamerManager.State}");
                Console.WriteLine ();

                var file = streamerManager.Files[0];
                var rng = new Random (0x4D53);

                // ================================================================
                Console.WriteLine ("--- Test 1 ---");
                Stream s1 = null, s2 = null, s3 = null;
                try {
                    s1 = await streamerManager.StreamProvider.CreateStreamAsync (file, prebuffer: false, CancellationToken.None);
                    s2 = await streamerManager.StreamProvider.CreateStreamAsync (file, prebuffer: false, CancellationToken.None);
                    s3 = await streamerManager.StreamProvider.CreateStreamAsync (file, prebuffer: false, CancellationToken.None);
                    if (s1.Length == file.Length && s2.Length == file.Length && s3.Length == file.Length) {
                        Console.WriteLine ($"  PASSED");
                        passed++;
                    } else {
                        Console.WriteLine ($"  FAILED");
                        failed++;
                    }
                } catch (Exception ex) {
                    Console.WriteLine ($"  FAILED - {ex.GetType ().Name}");
                    failed++;
                }

                // ================================================================
                Console.WriteLine ("--- Test 2 ---");
                if (s1 != null && s2 != null && s3 != null) {
                    try {
                        var buf = new byte[4096];
                        var r1 = await SeekReadVerify (s1, 0, buf, buf.Length);
                        var r2 = await SeekReadVerify (s2, file.Length / 3, buf, buf.Length);
                        var r3 = await SeekReadVerify (s3, file.Length * 2 / 3, buf, buf.Length);

                        if (r1.dataOk && r2.dataOk && r3.dataOk) {
                            Console.WriteLine ($"  PASSED");
                            passed++;
                        } else {
                            Console.WriteLine ($"  FAILED");
                            failed++;
                        }
                    } catch (Exception ex) {
                        Console.WriteLine ($"  FAILED - {ex.GetType ().Name}");
                        failed++;
                    }
                } else {
                    Console.WriteLine ("  SKIPPED");
                    failed++;
                }

                // ================================================================
                Console.WriteLine ("--- Test 3 ---");
                if (s1 != null && s2 != null && s3 != null) {
                    try {
                        long p1 = 0, p2 = file.Length / 2, p3 = file.Length - 4096;
                        s1.Seek (p1, SeekOrigin.Begin);
                        s2.Seek (p2, SeekOrigin.Begin);
                        s3.Seek (p3, SeekOrigin.Begin);

                        var b1 = new byte[4096];
                        var b2 = new byte[4096];
                        var b3 = new byte[4096];

                        var t1 = s1.ReadAsync (b1, 0, b1.Length);
                        var t2 = s2.ReadAsync (b2, 0, b2.Length);
                        var t3 = s3.ReadAsync (b3, 0, b3.Length);
                        await Task.WhenAll (t1, t2, t3);

                        bool ok = t1.Result > 0 && t2.Result > 0 && t3.Result > 0
                            && VerifyData (b1, t1.Result, p1)
                            && VerifyData (b2, t2.Result, p2)
                            && VerifyData (b3, t3.Result, p3)
                            && s1.Position == p1 + t1.Result
                            && s2.Position == p2 + t2.Result
                            && s3.Position == p3 + t3.Result;

                        Console.WriteLine (ok ? "  PASSED" : "  FAILED");
                        if (ok) passed++; else failed++;
                    } catch (Exception ex) {
                        Console.WriteLine ($"  FAILED - {ex.GetType ().Name}");
                        failed++;
                    }
                } else {
                    Console.WriteLine ("  SKIPPED");
                    failed++;
                }

                // ================================================================
                Console.WriteLine ("--- Test 4 ---");
                if (s1 != null && s2 != null) {
                    try {
                        long crossPos = (long) (rng.NextDouble () * (file.Length - 8192));
                        crossPos = crossPos - (crossPos % 16);
                        var ba = new byte[8192];
                        var bb = new byte[8192];

                        var ra = await SeekReadVerify (s1, crossPos, ba, ba.Length);
                        var rb = await SeekReadVerify (s2, crossPos, bb, bb.Length);

                        bool match = ra.bytesRead == rb.bytesRead && ra.dataOk && rb.dataOk;
                        if (match) {
                            for (int i = 0; i < ra.bytesRead; i++) {
                                if (ba[i] != bb[i]) { match = false; break; }
                            }
                        }

                        Console.WriteLine (match ? "  PASSED" : "  FAILED");
                        if (match) passed++; else failed++;
                    } catch (Exception ex) {
                        Console.WriteLine ($"  FAILED - {ex.GetType ().Name}");
                        failed++;
                    }
                } else {
                    Console.WriteLine ("  SKIPPED");
                    failed++;
                }

                // ================================================================
                Console.WriteLine ("--- Test 5 ---");
                if (s1 != null && s2 != null && s3 != null) {
                    try {
                        var streams = new[] { s1, s2, s3 };
                        var buf = new byte[2048];
                        bool allOk = true;
                        int ops = 0;

                        for (int round = 0; round < 20 && allOk; round++) {
                            foreach (var s in streams) {
                                long pos = (long) (rng.NextDouble () * (file.Length - buf.Length));
                                pos = pos - (pos % 16);
                                var result = await SeekReadVerify (s, pos, buf, buf.Length);
                                if (!result.dataOk || result.bytesRead <= 0) {
                                    allOk = false;
                                    break;
                                }
                                ops++;
                            }
                        }

                        if (allOk) {
                            Console.WriteLine ($"  PASSED");
                            passed++;
                        } else {
                            failed++;
                        }
                    } catch (Exception ex) {
                        Console.WriteLine ($"  FAILED - {ex.GetType ().Name}");
                        failed++;
                    }
                } else {
                    Console.WriteLine ("  SKIPPED");
                    failed++;
                }

                // ================================================================
                Console.WriteLine ("--- Test 6 ---");
                if (s1 != null && s2 != null && s3 != null) {
                    try {
                        bool ok = true;
                        var buf = new byte[1024];

                        for (int i = 0; i < 10 && ok; i++) {
                            long pos1 = (long) (rng.NextDouble () * (file.Length - buf.Length));
                            long pos2 = (long) (rng.NextDouble () * (file.Length - buf.Length));
                            long pos3 = (long) (rng.NextDouble () * (file.Length - buf.Length));
                            pos1 -= pos1 % 16; pos2 -= pos2 % 16; pos3 -= pos3 % 16;

                            s1.Seek (pos1, SeekOrigin.Begin);
                            s2.Seek (pos2, SeekOrigin.Begin);
                            s3.Seek (pos3, SeekOrigin.Begin);

                            if (s1.Position != pos1 || s2.Position != pos2 || s3.Position != pos3) {
                                Console.WriteLine ($"  FAILED");
                                ok = false;
                                break;
                            }

                            await s2.ReadAsync (buf, 0, buf.Length);
                            if (s1.Position != pos1 || s3.Position != pos3) {
                                Console.WriteLine ($"  FAILED");
                                ok = false;
                                break;
                            }
                        }

                        if (ok) {
                            Console.WriteLine ($"  PASSED");
                            passed++;
                        } else {
                            failed++;
                        }
                    } catch (Exception ex) {
                        Console.WriteLine ($"  FAILED - {ex.GetType ().Name}");
                        failed++;
                    }
                } else {
                    Console.WriteLine ("  SKIPPED");
                    failed++;
                }

                // ================================================================
                Console.WriteLine ("--- Test 7 ---");
                if (s1 != null && s2 != null && s3 != null) {
                    try {
                        s1.Dispose ();
                        s1 = null;

                        var buf = new byte[4096];
                        long p2 = file.Length / 4;
                        long p3 = file.Length * 3 / 4;
                        var r2 = await SeekReadVerify (s2, p2, buf, buf.Length);
                        var r3 = await SeekReadVerify (s3, p3, buf, buf.Length);

                        if (r2.dataOk && r3.dataOk) {
                            Console.WriteLine ($"  PASSED");
                            passed++;
                        } else {
                            Console.WriteLine ($"  FAILED");
                            failed++;
                        }
                    } catch (Exception ex) {
                        Console.WriteLine ($"  FAILED - {ex.GetType ().Name}");
                        failed++;
                    }
                } else {
                    Console.WriteLine ("  SKIPPED");
                    failed++;
                }

                // ================================================================
                Console.WriteLine ("--- Test 8 ---");
                if (s2 != null && s3 != null) {
                    try {
                        s2.Dispose ();
                        s2 = null;

                        var buf = new byte[4096];
                        bool ok = true;
                        for (int i = 0; i < 5 && ok; i++) {
                            long pos = (long) (rng.NextDouble () * (file.Length - buf.Length));
                            pos -= pos % 16;
                            var r = await SeekReadVerify (s3, pos, buf, buf.Length);
                            if (!r.dataOk || r.bytesRead <= 0)
                                ok = false;
                        }

                        Console.WriteLine (ok ? "  PASSED" : "  FAILED");
                        if (ok) passed++; else failed++;
                    } catch (Exception ex) {
                        Console.WriteLine ($"  FAILED - {ex.GetType ().Name}");
                        failed++;
                    }
                } else {
                    Console.WriteLine ("  SKIPPED");
                    failed++;
                }

                s1?.Dispose ();
                s2?.Dispose ();
                s3?.Dispose ();
            } catch (Exception ex) {
                Console.WriteLine ($"SETUP ERROR: {ex}");
                return 2;
            } finally {
                if (seederEngine != null) {
                    await seederEngine.StopAllAsync ();
                    seederEngine.Dispose ();
                }
                if (streamerEngine != null) {
                    await streamerEngine.StopAllAsync ();
                    streamerEngine.Dispose ();
                }
                tracker?.Dispose ();
                trackerListener?.Stop ();
                tempDir?.Refresh ();
                if (tempDir?.Exists == true)
                    tempDir.Delete (true);
            }

            Console.WriteLine ();
            Console.WriteLine ("=== Summary ===");
            Console.WriteLine ($"  Passed: {passed}/{total}");
            Console.WriteLine ($"  Failed: {failed}/{total}");
            Console.WriteLine ();
            Console.WriteLine (passed == total ? "ALL TESTS PASSED" : "TESTS FAILED");
            return passed == total ? 0 : 1;
        }

        static (TrackerServer tracker, ITrackerListener listener, int port) StartTracker ()
        {
            for (int port = 14000; port < 14100; port++) {
                try {
                    var tracker = new TrackerServer ();
                    tracker.AllowUnregisteredTorrents = true;
                    var listenAddress = $"http://{new IPEndPoint (IPAddress.Loopback, port)}/";
                    var listener = TrackerListenerFactory.CreateHttp (listenAddress);
                    listener.Start ();
                    tracker.RegisterListener (listener);
                    Console.WriteLine ($"Tracker started on port {port}");
                    return (tracker, listener, port);
                } catch {
                    continue;
                }
            }
            throw new Exception ("Could not find a free port for the tracker.");
        }

        static ClientEngine CreateEngine (int port, Factories factories)
        {
            var settings = new EngineSettings () with {
                ListenEndPoints = new Dictionary<string, IPEndPoint> {
                    { "ipv4", new IPEndPoint (IPAddress.Any, port) }
                }.ToImmutableDictionary (),
                ReportedListenEndPoints = new Dictionary<string, IPEndPoint> {
                    { "ipv4", new IPEndPoint (IPAddress.Loopback, 0) }
                }.ToImmutableDictionary (),
                AutoSaveLoadFastResume = false,
                EnableDht = false,
                AllowedTransports = ImmutableArray.Create (PeerTransport.Tcp),
                AllowPortForwarding = false,
                AllowLocalPeerDiscovery = false,
            };
            return new ClientEngine (settings, factories);
        }

        const int DemoPieceLength = Constants.BlockSize;

        static async Task<Torrent> CreateTorrent (FakePieceWriter writer, int trackerPort)
        {
            writer.PieceLength = DemoPieceLength;

            var files = new[] {
                new FileMapping ("Video.mp4", "Video.mp4", DemoPieceLength * 64),
                new FileMapping ("Subtitles.srt", "Subtitles.srt", DemoPieceLength * 8),
            };

            var source = new CustomTorrentFileSource {
                TorrentName = "MultiStreamDemo",
                Files = files,
            };

            var creator = new TorrentCreator (TorrentType.V1Only, Factories.Default.WithPieceWriterCreator (t => writer)) {
                PieceLength = DemoPieceLength,
            };
            creator.Announce = $"http://{new IPEndPoint (IPAddress.Loopback, trackerPort)}/announce";

            var encoded = await creator.CreateAsync (source);
            return Torrent.Load (encoded);
        }

        static async Task<TorrentManager> StartSeeder (ClientEngine engine, Torrent torrent, string saveDir)
        {
            var manager = await engine.AddAsync (torrent, saveDir, new TorrentSettings () with { CreateContainingDirectory = false });
            var fastResume = new FastResume (torrent.InfoHashes, new BitField (torrent.PieceCount ()).SetAll (true), new BitField (torrent.PieceCount ()));
            await manager.LoadFastResumeAsync (fastResume);

            var seeding = new TaskCompletionSource<bool> ();
            manager.TorrentStateChanged += (o, e) => {
                if (e.NewState == TorrentState.Seeding)
                    seeding.TrySetResult (true);
                else if (e.NewState == TorrentState.Error)
                    seeding.TrySetException (e.TorrentManager.Error.Exception);
            };

            await manager.StartAsync ();
            var cts = new CancellationTokenSource (TimeSpan.FromSeconds (30));
            cts.Token.Register (() => seeding.TrySetCanceled ());
            await seeding.Task;
            Console.WriteLine ("Seeder is seeding.");
            return manager;
        }

        static async Task<TorrentManager> StartStreamer (ClientEngine engine, Torrent torrent, string saveDir)
        {
            var manager = await engine.AddStreamingAsync (torrent, saveDir, new TorrentSettings () with {
                CreateContainingDirectory = false,
                MaximumConcurrentStreams = 0, // unlimited
            });
            var fastResume = new FastResume (torrent.InfoHashes, new BitField (torrent.PieceCount ()).SetAll (true), new BitField (torrent.PieceCount ()));
            await manager.LoadFastResumeAsync (fastResume);
            await manager.StartAsync ();
            return manager;
        }
    }
}