using System;
using System.Collections.Generic;
using System.Linq;
using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Threading.Tasks;

namespace TcpTest
{
    internal class EchoServer
    {
        public const int DefaultPort = 5000;

        public static async Task Server(int port = DefaultPort, CancellationToken ct = default)
        {
            var listener = new TcpListener(IPAddress.Any, port);
            listener.Start();
            Console.WriteLine($"Echo-сервер слушает TCP {port}.");

            try
            {
                while (!ct.IsCancellationRequested)
                {
                    TcpClient client;
                    try
                    {
                        client = await listener.AcceptTcpClientAsync(ct);
                    }
                    catch (OperationCanceledException)
                    {
                        break;
                    }

                    _ = HandleClientAsync(client, ct);
                }
            }
            finally
            {
                listener.Stop();
            }
        }

        private static async Task HandleClientAsync(TcpClient client, CancellationToken ct)
        {
            string remote = client.Client.RemoteEndPoint?.ToString() ?? "unknown";
            Console.WriteLine($"Подключился {remote}");

            try
            {
                using (client)
                await using (NetworkStream stream = client.GetStream())
                using (var reader = new StreamReader(stream, Encoding.UTF8, leaveOpen: true))
                await using (var writer = new StreamWriter(stream, new UTF8Encoding(false), leaveOpen: true)
                {
                    AutoFlush = true,
                    NewLine = "\n"
                })
                {
                    while (!ct.IsCancellationRequested)
                    {
                        string? line = await reader.ReadLineAsync(ct);
                        if (line is null)
                            break;

                        await writer.WriteLineAsync($"echo: {line}");
                    }
                }
            }
            catch (Exception ex) when (ex is IOException or SocketException or OperationCanceledException)
            {
            }
            finally
            {
                Console.WriteLine($"Отключился {remote}");
            }
        }
    }
}
