using System;
using System.Collections.Generic;
using System.Linq;
using System.Net.Sockets;
using System.Text;
using System.Threading.Tasks;

namespace TcpTest
{
    public static class ChatClient
    {
        public static async Task RunAsync(string host, int port, string userName)
        {
            using var cts = new CancellationTokenSource();
            Console.CancelKeyPress += (_, e) =>
            {
                e.Cancel = true;
                cts.Cancel();
            };

            try
            {
                using var client = new TcpClient();
                await client.ConnectAsync(host, port, cts.Token);
                NetworkStream stream = client.GetStream();

                // Отправляем имя первым кадром
                await FrameIO.WriteFrameAsync(stream, userName, cts.Token);
                Console.WriteLine($"Подключено к {host}:{port} как '{userName}'. Введите сообщение и нажмите Enter:");

                Task receiveTask = ReceiveLoopAsync(stream, cts.Token);
                Task sendTask = SendLoopAsync(stream, cts.Token);

                await Task.WhenAny(receiveTask, sendTask);
                cts.Cancel();

                await Task.WhenAll(IgnoreCancellation(receiveTask), IgnoreCancellation(sendTask));
            }
            catch (OperationCanceledException)
            {
                // Штатный выход по отмене
            }
            catch (Exception ex)
            {
                Console.WriteLine($"Ошибка подключения: {ex.Message}");
            }
        }

        private static async Task ReceiveLoopAsync(NetworkStream stream, CancellationToken ct)
        {
            try
            {
                while (!ct.IsCancellationRequested)
                {
                    string? frame = await FrameIO.ReadFrameAsync(stream, ct);
                    if (frame is null)
                    {
                        Console.WriteLine("\nСервер закрыл соединение.");
                        break;
                    }

                    Console.WriteLine(frame);
                }
            }
            catch (OperationCanceledException)
            {
            }
            catch (Exception ex)
            {
                Console.WriteLine($"\nПотеряно соединение с сервером: {ex.Message}");
            }
        }

        private static async Task SendLoopAsync(NetworkStream stream, CancellationToken ct)
        {
            try
            {
                while (!ct.IsCancellationRequested)
                {
                    string? line = await Task.Run(() => Console.ReadLine(), ct);
                    if (line is null)
                    {
                        break;
                    }

                    if (line.Length == 0)
                    {
                        continue;
                    }

                    await FrameIO.WriteFrameAsync(stream, line, ct);
                }
            }
            catch (OperationCanceledException)
            {
            }
            catch (Exception ex)
            {
                Console.WriteLine($"Не удалось отправить сообщение: {ex.Message}");
            }
        }

        private static async Task IgnoreCancellation(Task task)
        {
            try
            {
                await task;
            }
            catch (OperationCanceledException)
            {
            }
        }
    }
}
