//
// HttpStream.cs
//
// Authors:
//   Alan McGovern    alan.mcgovern@gmail.com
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
using System.Diagnostics;
using System.IO;
using System.Net;
using System.Threading;
using System.Threading.Tasks;

using MonoTorrent.Client;

namespace MonoTorrent.Streaming
{
    class HttpStream : IHttpStream
    {
        readonly SemaphoreSlim ReadLocker = new SemaphoreSlim (1);
        readonly CancellationTokenSource Cancellation = new CancellationTokenSource ();

        ClientEngine Engine { get; }
        Stream Stream { get; }

        public string HttpPrefix { get; }

        public string FullUri { get; }

        public string RelativeUri { get; }

        internal static HttpStream Create (ClientEngine engine, Stream stream)
        {
            var httpStream = new HttpStream (engine, stream);
            engine.HttpStreamingServer.Register (httpStream);
            return httpStream;
        }

        HttpStream (ClientEngine engine, Stream stream)
        {
            Engine = engine;
            Stream = stream;
            HttpPrefix = engine.Settings.HttpStreamingPrefix;
            RelativeUri = $"{Guid.NewGuid ()}/";
            FullUri = $"{HttpPrefix}{RelativeUri}";

            Cancellation.Token.Register (() => stream.SafeDispose ());
        }

        public void Dispose ()
        {
            if (Cancellation.IsCancellationRequested)
                return;

            Cancellation.Cancel ();
            Engine.HttpStreamingServer.Unregister (this);
        }

        internal async Task HandleRequestAsync (HttpListenerContext context, CancellationToken token)
        {
            using var linked = CancellationTokenSource.CreateLinkedTokenSource (token, Cancellation.Token);
            linked.Token.ThrowIfCancellationRequested ();

            long firstByte = 0;
            long lastByte = Stream.Length - 1;

            var range = context.Request.Headers["Range"];
            if (range != null && range.StartsWith ("bytes=")) {
                Debug.WriteLine (string.Format ("Client requested: {0}", range));
                var parts = range.Substring ("bytes=".Length).Split (new[] { '-' }, StringSplitOptions.RemoveEmptyEntries);
                if (parts.Length == 1) {
                    firstByte = long.Parse (parts[0]);
                } else if (parts.Length == 2) {
                    firstByte = long.Parse (parts[0]);
                    lastByte = long.Parse (parts[1]);
                }
            }

            if (lastByte > Stream.Length - 1)
                lastByte = Stream.Length - 1;

            var buffer = new byte[64 * 1024];
            context.Response.SendChunked = true;
            context.Response.AppendHeader ("Content-Range", $"bytes {firstByte}-{lastByte}");
            context.Response.AppendHeader ("Access-Control-Allow-Origin", "*");
            context.Response.AppendHeader ("Access-Control-Allow-Headers", "Content-Type,x-requested-with");
            context.Response.AppendHeader ("Access-Control-Allow-Methods", "GET,POST,PUT,HEAD,DELETE,OPTIONS");

            context.Response.StatusCode = (int) HttpStatusCode.PartialContent;
            context.Response.ContentLength64 = lastByte - firstByte + 1;
            Debug.WriteLine ($"Requested {firstByte} -> {lastByte}. Length: {context.Response.ContentLength64}");
            while (firstByte <= lastByte) {
                try {
                    await ReadLocker.WaitAsync (linked.Token).ConfigureAwait (false);
                    linked.Token.ThrowIfCancellationRequested ();
                    if (Stream.Position != firstByte)
                        Stream.Seek (firstByte, SeekOrigin.Begin);
                    var read = await Stream.ReadAsync (buffer, 0, (int) Math.Min (lastByte - firstByte + 1, buffer.Length), linked.Token).ConfigureAwait (false);
                    await context.Response.OutputStream.WriteAsync (buffer, 0, read, linked.Token).ConfigureAwait (false);
                    await context.Response.OutputStream.FlushAsync (linked.Token).ConfigureAwait (false);
                    firstByte += read;
                } finally {
                    ReadLocker.Release ();
                }
            }
            Debug.WriteLine ("Successfully transferred {0} -> {1}. Length: {2}", firstByte, lastByte, context.Response.ContentLength64);
        }
    }
}
