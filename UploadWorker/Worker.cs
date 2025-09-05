using Azure.Storage.Blobs;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using System.Text;

namespace UploadWorker
{
    public class Worker : BackgroundService
    {
        private readonly IChannel _channel;
        private readonly BlobContainerClient _container;

        public Worker()
        {
            var factory = new ConnectionFactory { HostName = "localhost" };
            var connection = factory.CreateConnectionAsync().Result;
            _channel = connection.CreateChannelAsync().Result;
            _channel.QueueDeclareAsync("upload-queue", exclusive: false).Wait();

            var blobService = new BlobServiceClient("UseDevelopmentStorage=true");
            _container = blobService.GetBlobContainerClient("uploads");
            _container.CreateIfNotExists();
        }

        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            var consumer = new AsyncEventingBasicConsumer(_channel);

            consumer.ReceivedAsync += async (ch, ea) =>
            {
                var fileNameBytes = ea.BasicProperties?.Headers?["FileName"];
                var fileName = Encoding.UTF8.GetString((byte[])fileNameBytes);

                var body = ea.Body.ToArray();
                var base64 = Encoding.UTF8.GetString(body);
                var fileBytes = Convert.FromBase64String(base64);

                using var ms = new MemoryStream(fileBytes);

                await _container.UploadBlobAsync(fileName, ms, stoppingToken);

                Console.WriteLine($"File {fileName} was uploaded successfully!");
            };

            await _channel.BasicConsumeAsync("upload-queue", true, consumer);
        }
    }
}
