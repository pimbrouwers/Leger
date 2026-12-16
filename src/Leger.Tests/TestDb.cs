namespace Leger.Tests;

using System.IO;
using Microsoft.Data.Sqlite;

public class TestDb : IDbConnectionFactory {
    private const string DbName = "Spiffy.Tests.db";
    private const string ConnectionString = $"Data Source={DbName}";

    public TestDb() {
        using var conn = CreateConnection();
        var sql = File.ReadAllText("test.sql");
        conn.Execute(sql);
    }

    public static string GenerateRandomString() =>
        Path.GetRandomFileName().Replace(".", "");

    public IDbConnection CreateConnection() {
        var conn = new SqliteConnection(ConnectionString);
        conn.CreateFunction<object, object>("ThrowCastError", _ =>
            throw new InvalidCastException("Forced cast error for testing"));
        return conn;
    }
}

[CollectionDefinition("TestDb")]
public class TestDbCollection : ICollectionFixture<TestDb> {
}

public class TestClass() {
    public TestClass(string description) : this() {
        Description = description;
    }

    public string Description { get; set; } = string.Empty;
}

public static class TestClassReader {
    public static TestClass Map(this IDataReader rd) =>
        new(rd.ReadString("description"));
}
