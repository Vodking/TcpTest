using System.Net.Sockets;
using System.Text;

namespace TcpTest
{
    internal class Program
    {
        static async Task Main(string[] args)
        {
            if (args.Length == 0)
            {
                Console.WriteLine("Ошибка: не переданы аргументы.");
                Console.WriteLine("Пример запуска сервера: server");
                Console.WriteLine("Пример запуска клиента чата: chat-client 26.12.249.200 5000 Alex");
                return;
            }

            switch (args[0].ToLowerInvariant())
            {
                case "server":
                    await Server();
                    break;

                case "client":
                    if (args.Length < 2 || string.IsNullOrWhiteSpace(args[1]))
                    {
                        Console.WriteLine("Ошибка: укажите host");
                        return;
                    }

                    string host = args[1];
                    await Client(host);
                    break;

                case "chat-client":
                    if (args.Length < 3)
                    {
                        Console.WriteLine("Ошибка: укажите host и port. Пример: chat-client 26.12.249.200 5000 Alex");
                        return;
                    }

                    string host2 = args[1];
                    if (!int.TryParse(args[2], out int port))
                    {
                        Console.WriteLine($"Ошибка: некорректный порт '{args[2]}'.");
                        return;
                    }

                    string name = args.Length >= 4 ? args[3] : "User";
                    await ChatClient.Client(host2, port, name);
                    break;

                case "chat-server":
                    await ChatServer.Server();
                    break;
            }



            static async Task Client(string host)
            {
                using var client = new TcpClient();
                await client.ConnectAsync(host, 5000); using NetworkStream stream = client.GetStream();
                using var reader = new StreamReader(stream, Encoding.UTF8);
                using var writer = new StreamWriter(stream, new UTF8Encoding(false)) { AutoFlush = true };


                string? raw = Console.ReadLine();
                while(raw != null)
                {
                    await writer.WriteLineAsync(raw);
                    Console.WriteLine(await reader.ReadLineAsync());
                    raw = Console.ReadLine();
                }

            }
            static async Task Server()
            {
                await EchoServer.Server();
            }
        }
    }
}
