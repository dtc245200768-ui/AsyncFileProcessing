using System.Text;
using System.Text.Json;
using FileApi.Data;
using Microsoft.EntityFrameworkCore;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using Shared.Contracts;

namespace ProcessingWorker;

public class Worker : BackgroundService
{
    private readonly ILogger<Worker> _logger;
    private readonly IConfiguration _configuration;
    private readonly IServiceScopeFactory _scopeFactory;

    public Worker(
        ILogger<Worker> logger,
        IConfiguration configuration,
        IServiceScopeFactory scopeFactory)
    {
        _logger = logger;
        _configuration = configuration;
        _scopeFactory = scopeFactory;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var hostName = _configuration["RabbitMq:HostName"] ?? "localhost";
        var port = int.Parse(_configuration["RabbitMq:Port"] ?? "5672");
        var userName = _configuration["RabbitMq:UserName"] ?? "guest";
        var password = _configuration["RabbitMq:Password"] ?? "guest";
        var queueName = _configuration["RabbitMq:QueueName"] ?? "file_processing_queue";
        var prefetchCount = ushort.Parse(_configuration["Processing:PrefetchCount"] ?? "1");

        var factory = new ConnectionFactory
        {
            HostName = hostName,
            Port = port,
            UserName = userName,
            Password = password
        };

        await using var connection = await factory.CreateConnectionAsync(stoppingToken);
        await using var channel = await connection.CreateChannelAsync(cancellationToken: stoppingToken);

        await channel.QueueDeclareAsync(
            queue: queueName,
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: null,
            cancellationToken: stoppingToken);

        await channel.BasicQosAsync(
            prefetchSize: 0,
            prefetchCount: prefetchCount,
            global: false,
            cancellationToken: stoppingToken);

        _logger.LogInformation(
            "ProcessingWorker đang lắng nghe queue '{QueueName}' tại {Host}:{Port}...",
            queueName, hostName, port);

        var consumer = new AsyncEventingBasicConsumer(channel);
        consumer.ReceivedAsync += async (_, eventArgs) =>
        {
            var rawPayload = Encoding.UTF8.GetString(eventArgs.Body.ToArray());

            FileUploadedEvent? message;
            try
            {
                message = JsonSerializer.Deserialize<FileUploadedEvent>(
                    rawPayload,
                    new JsonSerializerOptions { PropertyNameCaseInsensitive = true });
            }
            catch (JsonException ex)
            {
                _logger.LogError(ex, "JSON không hợp lệ (DeliveryTag={Tag}). Payload: {Payload}",
                    eventArgs.DeliveryTag, rawPayload);
                await channel.BasicNackAsync(eventArgs.DeliveryTag, multiple: false, requeue: false, stoppingToken);
                return;
            }

            if (message is null || message.JobId == Guid.Empty)
            {
                _logger.LogWarning("Message thiếu JobId hợp lệ (DeliveryTag={Tag}). Payload: {Payload}",
                    eventArgs.DeliveryTag, rawPayload);
                await channel.BasicNackAsync(eventArgs.DeliveryTag, multiple: false, requeue: false, stoppingToken);
                return;
            }

            try
            {
                await ProcessSingleJobAsync(message, stoppingToken);
                await channel.BasicAckAsync(eventArgs.DeliveryTag, multiple: false, stoppingToken);
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Lỗi hệ thống khi xử lý JobId={JobId}, thực hiện Nack.", message.JobId);
                await channel.BasicNackAsync(eventArgs.DeliveryTag, multiple: false, requeue: false, stoppingToken);
            }
        };

        await channel.BasicConsumeAsync(
            queue: queueName,
            autoAck: false,
            consumer: consumer,
            cancellationToken: stoppingToken);

        await Task.Delay(Timeout.Infinite, stoppingToken);
    }

    private async Task ProcessSingleJobAsync(FileUploadedEvent message, CancellationToken ct)
    {
        using var scope = _scopeFactory.CreateScope();
        var dbContext = scope.ServiceProvider.GetRequiredService<AppDbContext>();

        var job = await dbContext.FileJobs.FirstOrDefaultAsync(j => j.Id == message.JobId, ct);
        if (job is null)
        {
            _logger.LogWarning("Không tìm thấy bản ghi FileJob với Id={JobId} trong PostgreSQL.", message.JobId);
            return;
        }

        job.Status = FileJobStatus.Processing;
        job.ErrorMessage = null;
        await dbContext.SaveChangesAsync(ct);
        _logger.LogInformation("Job {JobId} ({FileName}) -> Processing", job.Id, message.FileName);

        var delayMs = int.TryParse(_configuration["Processing:SimulatedDelayMs"], out var ms) ? ms : 1500;

        try
        {
            if (string.IsNullOrWhiteSpace(message.StoredPath) || !File.Exists(message.StoredPath))
            {
                throw new FileNotFoundException($"File không tồn tại trên đĩa: '{message.StoredPath}'");
            }

            await Task.Delay(delayMs, ct);

            var fileInfo = new FileInfo(message.StoredPath);
            var content = await File.ReadAllTextAsync(message.StoredPath, ct);

            var lineCount = content.Length == 0 ? 0 : content.Split('\n').Length;
            var wordCount = content.Split((char[]?)null, StringSplitOptions.RemoveEmptyEntries).Length;
            var charCount = content.Length;

            job.Status = FileJobStatus.Completed;
            job.ResultSummary =
                $"File '{message.FileName}' xử lý thành công: {lineCount} dòng, {wordCount} từ, {charCount} ký tự, {fileInfo.Length} bytes.";
            job.CompletedAtUtc = DateTime.UtcNow;
            job.ErrorMessage = null;
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (Exception ex)
        {
            job.Status = FileJobStatus.Failed;
            job.ErrorMessage = ex.Message;
            job.ResultSummary = null;
            job.CompletedAtUtc = DateTime.UtcNow;
            _logger.LogWarning(ex, "Job {JobId} xử lý thất bại.", job.Id);
        }

        await dbContext.SaveChangesAsync(ct);
        _logger.LogInformation("Job {JobId} kết thúc với trạng thái {Status}.", job.Id, job.Status);
    }
}