using System.Net.Http.Json;
using System.Text.Json;
using Microsoft.Extensions.Configuration;

var config = new ConfigurationBuilder()
    .SetBasePath(AppContext.BaseDirectory)
    .AddJsonFile("appsettings.json", optional: true)
    .Build();

var baseUrl = (config["FileApi:BaseUrl"] ?? "http://localhost:5102").TrimEnd('/');
var pollIntervalMs = int.TryParse(config["FileApi:PollIntervalMs"], out var ms) ? ms : 1000;
var maxAttempts = int.TryParse(config["FileApi:MaxPollAttempts"], out var max) ? max : 30;

using var http = new HttpClient { BaseAddress = new Uri(baseUrl) };
var jsonOptions = new JsonSerializerOptions { PropertyNameCaseInsensitive = true };

while (true)
{
    Console.WriteLine("\n=== AsyncFileProcessing ClientApp ===");
    Console.WriteLine("1. Upload file & theo doi trang thai");
    Console.WriteLine("2. Kiem tra trang thai theo JobId");
    Console.WriteLine("0. Thoat");
    Console.Write("Chon: ");
    var choice = Console.ReadLine()?.Trim();

    if (choice == "0") break;

    if (choice == "1")
    {
        Console.Write("Nhap duong dan file (vd: NuGet.Config): ");
        var path = Console.ReadLine()?.Trim().Trim('"');
        if (string.IsNullOrWhiteSpace(path) || !File.Exists(path))
        {
            Console.WriteLine("File khong ton tai.");
            continue;
        }

        try
        {
            using var form = new MultipartFormDataContent();
            await using var stream = File.OpenRead(path);
            form.Add(new StreamContent(stream), "file", Path.GetFileName(path));

            var uploadRes = await http.PostAsync("/api/files/upload", form);
            var uploadBody = await uploadRes.Content.ReadAsStringAsync();
            if (!uploadRes.IsSuccessStatusCode)
            {
                Console.WriteLine($"Upload loi ({(int)uploadRes.StatusCode}): {uploadBody}");
                continue;
            }

            using var doc = JsonDocument.Parse(uploadBody);
            var jobId = doc.RootElement.TryGetProperty("jobId", out var jid) ? jid.GetString() : null;
            Console.WriteLine($"Da nhan jobId: {jobId}");

            if (!string.IsNullOrWhiteSpace(jobId))
                await PollJobAsync(http, jobId, pollIntervalMs, maxAttempts, jsonOptions);
        }
        catch (HttpRequestException ex)
        {
            Console.WriteLine($"Khong ket noi duoc toi FileApi ({baseUrl}): {ex.Message}");
        }
    }
    else if (choice == "2")
    {
        Console.Write("Nhap JobId: ");
        var jobId = Console.ReadLine()?.Trim();
        if (!string.IsNullOrWhiteSpace(jobId))
            await PollJobAsync(http, jobId, pollIntervalMs, 1, jsonOptions);
    }
}

static async Task PollJobAsync(
    HttpClient http,
    string jobId,
    int intervalMs,
    int maxAttempts,
    JsonSerializerOptions jsonOptions)
{
    for (var i = 1; i <= maxAttempts; i++)
    {
        try
        {
            var res = await http.GetAsync($"/api/files/{jobId}");
            if (!res.IsSuccessStatusCode)
            {
                Console.WriteLine($"GET loi ({(int)res.StatusCode})");
                return;
            }

            var job = await res.Content.ReadFromJsonAsync<JobDto>(jsonOptions);
            if (job is null) return;

            Console.WriteLine($"[{i}/{maxAttempts}] {job.FileName} | Status={job.Status} | Summary={job.ResultSummary}");

            if (job.Status is 2 or 3)
            {
                if (!string.IsNullOrWhiteSpace(job.ErrorMessage))
                    Console.WriteLine($"ErrorMessage: {job.ErrorMessage}");
                Console.WriteLine($"CompletedAtUtc: {job.CompletedAtUtc}");
                return;
            }
        }
        catch (HttpRequestException ex)
        {
            Console.WriteLine($"Loi khi polling job: {ex.Message}");
            return;
        }

        await Task.Delay(intervalMs);
    }

    Console.WriteLine("Het so lan polling, job van dang xu ly.");
}

record JobDto(
    Guid Id,
    string? FileName,
    long FileSizeBytes,
    int Status,
    string? ResultSummary,
    string? ErrorMessage,
    DateTime? CreatedAtUtc,
    DateTime? CompletedAtUtc);
