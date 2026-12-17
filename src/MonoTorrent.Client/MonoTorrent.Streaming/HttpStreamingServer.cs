//
// HttpStreamingServer.cs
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
using System.Diagnostics;
using System.Net;
using System.Threading;
using System.Threading.Tasks;

using MonoTorrent.Client;

namespace MonoTorrent.Streaming
{
    /// <summary>
    /// One HttpListener per engine, multiplexing registered <see cref="HttpStream"/> sessions
    /// by their relative URI. A second HTTP client connecting to an already-busy session URI
    /// is rejected instead of taking over the playhead.
    /// </summary>
    sealed class HttpStreamingServer : IDisposable
    {
        readonly object locker = new object ();
        readonly Dictionary<string, HttpStream> sessions = new Dictionary<string, HttpStream> (StringComparer.OrdinalIgnoreCase);
        readonly HashSet<string> busyUris = new HashSet<string> (StringComparer.OrdinalIgnoreCase);

        CancellationTokenSource? Cancellation { get; set; }
        HttpListener? Listener { get; set; }

        public string HttpPrefix { get; }

        public HttpStreamingServer (string httpPrefix)
        {
            HttpPrefix = httpPrefix ?? throw new ArgumentNullException (nameof (httpPrefix));
        }

        public void Register (HttpStream stream)
        {
            lock (locker) {
                EnsureStarted ();
                sessions[stream.RelativeUri] = stream;
            }
        }

        public void Unregister (HttpStream stream)
        {
            lock (locker) {
                sessions.Remove (stream.RelativeUri);
                busyUris.Remove (stream.RelativeUri);
                if (sessions.Count == 0)
                    StopListener ();
            }
        }

        void EnsureStarted ()
        {
            if (Listener != null)
                return;

            Listener = new HttpListener ();
            Listener.Prefixes.Add (HttpPrefix);
            Listener.Start ();
            Cancellation = new CancellationTokenSource ();
            Cancellation.Token.Register (() => Listener.SafeDispose ());
            ListenForMediaPlayersAsync (Listener, Cancellation.Token);
        }

        void StopListener ()
        {
            Cancellation?.Cancel ();
            Cancellation = null;
            Listener = null;
        }

        async void ListenForMediaPlayersAsync (HttpListener listener, CancellationToken token)
        {
            while (!token.IsCancellationRequested) {
                try {
                    var context = await listener.GetContextAsync ().ConfigureAwait (false);
                    HandleContext (context, token);
                } catch {
                    // Listener stopped or aborted.
                }
            }
        }

        async void HandleContext (HttpListenerContext context, CancellationToken token)
        {
            try {
                var absolute = context.Request.Url!;
                var prefixUri = new Uri (HttpPrefix);
                var relative = absolute.AbsolutePath;
                if (relative.StartsWith (prefixUri.AbsolutePath, StringComparison.OrdinalIgnoreCase))
                    relative = relative.Substring (prefixUri.AbsolutePath.Length);
                if (!relative.EndsWith ("/", StringComparison.Ordinal))
                    relative += "/";

                HttpStream? stream;
                lock (locker) {
                    if (!sessions.TryGetValue (relative, out stream)) {
                        // Also try matching the first path segment as the session guid.
                        var segments = relative.Trim ('/').Split ('/');
                        if (segments.Length > 0) {
                            var key = segments[0] + "/";
                            sessions.TryGetValue (key, out stream);
                            if (stream != null)
                                relative = key;
                        }
                    }

                    if (stream == null) {
                        context.Response.StatusCode = (int) HttpStatusCode.NotFound;
                        context.Response.Close ();
                        return;
                    }

                    if (!busyUris.Add (relative)) {
                        // A second client on the same URI is rejected instead of taking over.
                        context.Response.StatusCode = (int) HttpStatusCode.Conflict;
                        context.Response.Close ();
                        return;
                    }
                }

                try {
                    using (context.Response)
                        await stream.HandleRequestAsync (context, token).ConfigureAwait (false);
                } finally {
                    lock (locker)
                        busyUris.Remove (relative);
                }
            } catch (Exception ex) {
                Debug.WriteLine ("HTTP streaming request failed - {0}", ex.Message);
                try { context.Response.Abort (); } catch { }
            }
        }

        public void Dispose ()
        {
            lock (locker) {
                sessions.Clear ();
                busyUris.Clear ();
                StopListener ();
            }
        }
    }
}
