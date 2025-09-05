using RabbitMQ.Client;
using System.Text;

var builder = WebApplication.CreateBuilder(args);
var app = builder.Build();

app.MapPost("/upload", async (IFormFile file) =>
{
    var factory = new ConnectionFactory { HostName = "localhost" };
    using var connection = await factory.CreateConnectionAsync();
    using var channel = await connection.CreateChannelAsync();

    using var ms = new MemoryStream();
    await file.CopyToAsync(ms);
    var fileBytes = ms.ToArray();

    var message = Convert.ToBase64String(fileBytes);
    var encodedMessage = Encoding.UTF8.GetBytes(message);

    var metadata = new BasicProperties
    {
        Headers = new Dictionary<string, object?> { { "FileName", file.FileName } }
    };

    await channel.BasicPublishAsync("", "upload-queue", mandatory: true, basicProperties: metadata, encodedMessage);

    return Results.Ok($"Request to upload the file {file.FileName} was accepted!");
}).DisableAntiforgery();

app.Run();
