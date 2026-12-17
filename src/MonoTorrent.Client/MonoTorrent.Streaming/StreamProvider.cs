//
// StreamProvider.cs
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
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

using MonoTorrent.Client;
using MonoTorrent.PiecePicking;

namespace MonoTorrent.Streaming
{
    /// <summary>
    /// Prepare the TorrentManager so individual files can be accessed while they are downloading.
    /// Supports an unlimited number of concurrent streams when
    /// <see cref="TorrentSettings.MaximumConcurrentStreams"/> is set to 0; the default of 1
    /// preserves historical single-stream behaviour.
    /// </summary>
    public class StreamProvider
    {
        readonly object locker = new object ();
        readonly List<LocalStream> activeStreams = new List<LocalStream> ();

        CancellationTokenSource Cancellation { get; set; }
        TorrentManager Manager { get; }
        IStreamingPieceRequester PieceRequester { get; }
        IMultiStreamPieceRequester? MultiStreamRequester { get; }

        internal StreamProvider (TorrentManager manager, IStreamingPieceRequester pieceRequester)
        {
            Cancellation = new CancellationTokenSource ();
            Manager = manager;
            PieceRequester = pieceRequester;
            MultiStreamRequester = pieceRequester as IMultiStreamPieceRequester;
        }

        /// <summary>
        /// The number of currently open (non-disposed) streams.
        /// </summary>
        public int ActiveStreamCount {
            get {
                lock (locker) {
                    activeStreams.RemoveAll (s => s.Disposed);
                    return activeStreams.Count;
                }
            }
        }

        /// <summary>
        /// Creates a <see cref="Stream"/> which can be used to access the given <see cref="TorrentFile"/>
        /// while it is downloading. This stream is seekable and readable. The first and last pieces of
        /// this file will be buffered before the stream is created.
        /// </summary>
        /// <param name="file">The file to open</param>
        /// <returns></returns>
        public Task<Stream> CreateStreamAsync (ITorrentManagerFile file)
            => CreateStreamAsync (file, prebuffer: true, CancellationToken.None);

        /// <summary>
        /// Creates a <see cref="Stream"/> which can be used to access the given <see cref="TorrentFile"/>
        /// while it is downloading. This stream is seekable and readable. The first and last pieces of
        /// this file will be buffered before the stream is created.
        /// </summary>
        /// <param name="file">The file to open</param>
        /// <param name="token">The cancellation token</param>
        /// <returns></returns>
        public Task<Stream> CreateStreamAsync (ITorrentManagerFile file, CancellationToken token)
            => CreateStreamAsync (file, prebuffer: true, token);

        /// <summary>
        /// Creates a <see cref="Stream"/> which can be used to access the given <see cref="TorrentFile"/>
        /// while it is downloading. This stream is seekable and readable. The first and last pieces of
        /// this file will be buffered before the stream is created if <paramref name="prebuffer"/> is
        /// set to true.
        /// </summary>
        /// <param name="file">The file to open</param>
        /// <param name="prebuffer">True if the first and last piece should be downloaded before the Stream is created.</param>
        /// <returns></returns>
        public Task<Stream> CreateStreamAsync (ITorrentManagerFile file, bool prebuffer)
            => CreateStreamAsync (file, prebuffer, CancellationToken.None);

        /// <summary>
        /// Creates a <see cref="Stream"/> which can be used to access the given <see cref="TorrentFile"/>
        /// while it is downloading. This stream is seekable and readable. The first and last pieces of
        /// this file will be buffered before the stream is created if <paramref name="prebuffer"/> is
        /// set to true.
        /// </summary>
        /// <param name="file">The file to open</param>
        /// <param name="prebuffer">True if the first and last piece should be downloaded before the Stream is created.</param>
        /// <param name="token">The cancellation token.</param>
        /// <returns></returns>
        public async Task<Stream> CreateStreamAsync (ITorrentManagerFile file, bool prebuffer, CancellationToken token)
        {
            if (file == null)
                throw new ArgumentNullException (nameof (file));
            if (Manager.Files == null)
                throw new InvalidOperationException ("The metadata for this torrent has not been downloaded. You must call WaitForMetadataAsync before creating a stream.");
            if (Manager.State == TorrentState.Stopped || Manager.State == TorrentState.Stopping || Manager.State == TorrentState.Error)
                throw new InvalidOperationException ($"The torrent state was {Manager.State}. StreamProvider cannot be used unless the torrent manager has been successfully started.");
            if (!Manager.Files.Contains (file))
                throw new ArgumentException ("The TorrentFile is not from this TorrentManager", nameof (file));

            LocalStream stream;
            lock (locker) {
                activeStreams.RemoveAll (s => s.Disposed);
                int max = Manager.Settings.MaximumConcurrentStreams;
                if (max > 0 && activeStreams.Count >= max)
                    throw new InvalidOperationException (
                        max == 1
                            ? "You must Dispose the previous stream before creating a new one."
                            : $"The maximum number of concurrent streams ({max}) has been reached. Dispose an existing stream or raise {nameof (TorrentSettings.MaximumConcurrentStreams)}.");

                StreamSessionId sessionId = StreamSessionId.None;
                if (MultiStreamRequester != null)
                    sessionId = MultiStreamRequester.Register (file, 0);

                stream = new LocalStream (Manager, file, PieceRequester, MultiStreamRequester, sessionId);
                activeStreams.Add (stream);
            }

            try {
                var tcs = CancellationTokenSource.CreateLinkedTokenSource (Cancellation.Token, token);
                if (prebuffer) {
                    stream.Seek (stream.Length - Manager.Torrent!.PieceLength * 2, SeekOrigin.Begin);
                    await stream.ReadAsync (new byte[1], 0, 1, tcs.Token);

                    stream.Seek (0, SeekOrigin.Begin);
                    await stream.ReadAsync (new byte[1], 0, 1, tcs.Token);
                }

                tcs.Token.ThrowIfCancellationRequested ();
                stream.Seek (0, SeekOrigin.Begin);
            } catch {
                stream.Dispose ();
                lock (locker)
                    activeStreams.Remove (stream);
                throw;
            }
            return stream;
        }

        /// <summary>
        /// Creates a <see cref="Stream"/> which can be used to access the given <see cref="TorrentFile"/>
        /// while it is downloading. This stream is seekable and readable.
        /// </summary>
        /// <param name="file">The file to open</param>
        /// <returns></returns>
        public Task<IHttpStream> CreateHttpStreamAsync (ITorrentManagerFile file)
            => CreateHttpStreamAsync (file, prebuffer: true, CancellationToken.None);

        /// <summary>
        /// Creates a <see cref="Stream"/> which can be used to access the given <see cref="TorrentFile"/>
        /// while it is downloading. This stream is seekable and readable.
        /// </summary>
        /// <param name="file">The file to open</param>
        /// <param name="token">The cancellation token</param>
        /// <returns></returns>
        public Task<IHttpStream> CreateHttpStreamAsync (ITorrentManagerFile file, CancellationToken token)
            => CreateHttpStreamAsync (file, prebuffer: true, token);

        /// <summary>
        /// Creates a <see cref="Stream"/> which can be used to access the given <see cref="TorrentFile"/>
        /// while it is downloading. This stream is seekable and readable.
        /// </summary>
        /// <param name="file">The file to open</param>
        /// <param name="prebuffer">True if the first and last piece should be downloaded before the Stream is created.</param>
        /// <returns></returns>
        public Task<IHttpStream> CreateHttpStreamAsync (ITorrentManagerFile file, bool prebuffer)
            => CreateHttpStreamAsync (file, prebuffer, CancellationToken.None);


        /// <summary>
        /// Creates a <see cref="Stream"/> which can be used to access the given <see cref="TorrentFile"/>
        /// while it is downloading. This stream is seekable and readable.
        /// </summary>
        /// <param name="file">The file to open</param>
        /// <param name="prebuffer">True if the first and last piece should be downloaded before the Stream is created.</param>
        /// <param name="token">The cancellation token</param>
        /// <returns></returns>

        public async Task<IHttpStream> CreateHttpStreamAsync (ITorrentManagerFile file, bool prebuffer, CancellationToken token)
        {
            var stream = await CreateStreamAsync (file, prebuffer, token);
            var httpStreamer = HttpStream.Create (Manager.Engine!, stream);
            return httpStreamer;
        }

        internal void NotifyStreamDisposed (LocalStream stream)
        {
            lock (locker)
                activeStreams.Remove (stream);
        }
    }
}
