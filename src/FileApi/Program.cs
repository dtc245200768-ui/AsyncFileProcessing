using FileApi.Data;
using FileApi.Models;
using FileApi.Services;
using Microsoft.EntityFrameworkCore;
using Shared.Contracts;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddDbContext<AppDbContext>(options =>
    options.UseNpgsql(builder.Configuration.GetConnectionString("DefaultConnection")));

builder.Services.AddScoped<RabbitMqPublisher>();
builder.Services.AddOpenApi();

var app = builder.Build();

if (app.Environment.IsDevelopment())
{
    app.MapOpenApi();
}

app.MapPost("/api/files/upload", async (
    IFormFile file,
    AppDbContext dbContext,
    RabbitMqPublisher publisher,
    IConfiguration config) =>
{
    if (file is null || file.Length == 0)
        return Results.BadRequest(new { message = "Vui lòng chọn file hợp lệ." });

    var jobId = Guid.NewGuid();
    var storageFolder = Path.GetFullPath(config["Storage:SharedFolder"] ?? "../../shared-storage");
    Directory.CreateDirectory(storageFolder);

    var storedFileName = $"{jobId}_{Path.GetFileName(file.FileName)}";
    var storedPath = Path.Combine(storageFolder, storedFileName);

    await using (var stream = new FileStream(storedPath, FileMode.Create))
    {
        await file.CopyToAsync(stream);
    }

    var createdAt = DateTime.UtcNow;

    var fileJob = new FileJob
    {
        Id = jobId,
        FileName = file.FileName,
        StoredPath = storedPath,
        FileSizeBytes = file.Length,
        Status = FileJobStatus.Pending,
        CreatedAtUtc = createdAt
    };

    dbContext.FileJobs.Add(fileJob);
    await dbContext.SaveChangesAsync();

    var eventMessage = new FileUploadedEvent(jobId, file.FileName, storedPath, createdAt);

    await publisher.PublishFileUploadedAsync(eventMessage);

    return Results.Accepted($"/api/files/{jobId}", new
    {
        jobId,
        fileName = file.FileName,
        status = fileJob.Status.ToString(),
        message = "File đã được tiếp nhận và đưa vào hàng đợi xử lý."
    });
})
.DisableAntiforgery();

app.MapGet("/api/files/{id:guid}", async (Guid id, AppDbContext dbContext) =>
{
    var job = await dbContext.FileJobs.FindAsync(id);
    return job is not null ? Results.Ok(job) : Results.NotFound();
});

app.MapGet("/api/files", async (AppDbContext dbContext) =>
{
    var jobs = await dbContext.FileJobs
        .OrderByDescending(j => j.CreatedAtUtc)
        .ToListAsync();
    return Results.Ok(jobs);
});

app.Run();
