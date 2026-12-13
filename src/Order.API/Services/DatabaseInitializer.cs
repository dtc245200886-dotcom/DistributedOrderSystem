using System.Data.Common;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;
using Order.Persistence.Data;

namespace Order.API.Services;

public static class DatabaseInitializer
{
    private static readonly string[] LegacyTables =
    [
        "Orders",
        "OrderItems",
        "OutboxMessages",
        "ProcessedMessages"
    ];

    public static async Task MigrateAsync(
        OrderDbContext db,
        ILogger logger,
        CancellationToken cancellationToken = default)
    {
        if (db.Database.ProviderName == "Microsoft.EntityFrameworkCore.Sqlite")
        {
            await db.Database.EnsureCreatedAsync(cancellationToken);
            return;
        }

        var migrations = db.Database.GetMigrations().ToArray();
        if (migrations.Length == 0)
        {
            throw new InvalidOperationException("No database migrations were found.");
        }

        if (db.Database.IsNpgsql())
        {
            await AdoptLegacySchemaAsync(db, migrations[0], logger, cancellationToken);
        }

        await db.Database.MigrateAsync(cancellationToken);
    }

    private static async Task AdoptLegacySchemaAsync(
        OrderDbContext db,
        string baselineMigration,
        ILogger logger,
        CancellationToken cancellationToken)
    {
        if ((await db.Database.GetAppliedMigrationsAsync(cancellationToken)).Any())
        {
            return;
        }

        var existingTables = await CountLegacyTablesAsync(db, cancellationToken);
        if (existingTables == 0)
        {
            return;
        }

        var expectedColumns = await CountLegacyColumnsAsync(db, cancellationToken);
        if (existingTables != LegacyTables.Length || expectedColumns != 18)
        {
            throw new InvalidOperationException(
                $"Found an incomplete or incompatible legacy database schema " +
                $"({existingTables} of {LegacyTables.Length} expected tables, {expectedColumns} of 18 expected columns). " +
                "Back up the database and reconcile its schema before applying migrations.");
        }

        var connection = db.Database.GetDbConnection();
        var historyTableExists = await TableExistsAsync(
            connection,
            "__EFMigrationsHistory",
            cancellationToken);
        if (!historyTableExists)
        {
            var historyRepository = db.GetService<IHistoryRepository>();
            await db.Database.ExecuteSqlRawAsync(
                historyRepository.GetCreateScript(),
                cancellationToken);
        }

        await db.Database.ExecuteSqlInterpolatedAsync(
            $"""
            INSERT INTO "__EFMigrationsHistory" ("MigrationId", "ProductVersion")
            VALUES ({baselineMigration}, {ProductInfo.GetVersion()})
            ON CONFLICT ("MigrationId") DO NOTHING
            """,
            cancellationToken);

        logger.LogInformation(
            "Adopted the existing order database schema at baseline migration {MigrationId}.",
            baselineMigration);
    }

    private static async Task<int> CountLegacyTablesAsync(
        OrderDbContext db,
        CancellationToken cancellationToken)
    {
        await using var command = db.Database.GetDbConnection().CreateCommand();
        command.CommandText = """
            SELECT COUNT(*)
            FROM information_schema.tables
            WHERE table_schema = 'public'
              AND table_name = ANY (@tableNames)
            """;

        var parameter = command.CreateParameter();
        parameter.ParameterName = "tableNames";
        parameter.Value = LegacyTables;
        command.Parameters.Add(parameter);

        await db.Database.OpenConnectionAsync(cancellationToken);
        try
        {
            return Convert.ToInt32(await command.ExecuteScalarAsync(cancellationToken));
        }
        finally
        {
            await db.Database.CloseConnectionAsync();
        }
    }

    private static async Task<int> CountLegacyColumnsAsync(
        OrderDbContext db,
        CancellationToken cancellationToken)
    {
        await using var command = db.Database.GetDbConnection().CreateCommand();
        command.CommandText = """
            SELECT COUNT(*)
            FROM information_schema.columns
            WHERE table_schema = 'public'
              AND (table_name, column_name) IN (
                  ('Orders', 'Id'),
                  ('Orders', 'CustomerName'),
                  ('Orders', 'TotalAmount'),
                  ('Orders', 'Status'),
                  ('Orders', 'CreatedAt'),
                  ('Orders', 'UpdatedAt'),
                  ('OrderItems', 'Id'),
                  ('OrderItems', 'OrderId'),
                  ('OrderItems', 'ProductName'),
                  ('OrderItems', 'Quantity'),
                  ('OrderItems', 'UnitPrice'),
                  ('OutboxMessages', 'Id'),
                  ('OutboxMessages', 'EventType'),
                  ('OutboxMessages', 'Payload'),
                  ('OutboxMessages', 'CreatedAt'),
                  ('OutboxMessages', 'PublishedAt'),
                  ('ProcessedMessages', 'Id'),
                  ('ProcessedMessages', 'ProcessedAt')
              )
            """;

        await db.Database.OpenConnectionAsync(cancellationToken);
        try
        {
            return Convert.ToInt32(await command.ExecuteScalarAsync(cancellationToken));
        }
        finally
        {
            await db.Database.CloseConnectionAsync();
        }
    }

    private static async Task<bool> TableExistsAsync(
        DbConnection connection,
        string tableName,
        CancellationToken cancellationToken)
    {
        var closeConnection = connection.State != System.Data.ConnectionState.Open;
        if (closeConnection)
        {
            await connection.OpenAsync(cancellationToken);
        }

        try
        {
            await using var command = connection.CreateCommand();
            command.CommandText = """
                SELECT EXISTS (
                    SELECT 1
                    FROM information_schema.tables
                    WHERE table_schema = 'public'
                      AND table_name = @tableName
                )
                """;

            var parameter = command.CreateParameter();
            parameter.ParameterName = "tableName";
            parameter.Value = tableName;
            command.Parameters.Add(parameter);

            return (bool)(await command.ExecuteScalarAsync(cancellationToken) ?? false);
        }
        finally
        {
            if (closeConnection)
            {
                await connection.CloseAsync();
            }
        }
    }
}
