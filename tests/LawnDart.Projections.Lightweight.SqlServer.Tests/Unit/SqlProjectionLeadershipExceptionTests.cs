using System.Reflection;
using LawnDart.Projections.Lightweight.Hosting;
using LawnDart.Projections.Lightweight.SqlServer;
using Microsoft.Data.SqlClient;

namespace LawnDart.Projections.Lightweight.SqlServer.Tests.Unit;

public class SqlProjectionLeadershipExceptionTests
{
    [Fact]
    public void MapFlushException_MapsSqlError51001ToLeadershipLost()
    {
        var sql = SqlExceptionFactory.Create(51001, "The checkpoint for Cart:v1 on node 0 was not saved. This copy started with epoch 1 and the stored epoch is 2. Another copy has taken the lead.");

        var mapped = SqlCheckpointStore.MapFlushException(sql);

        var lost = Assert.IsType<ProjectionLeadershipLostException>(mapped);
        Assert.Same(sql, lost.InnerException);
        Assert.Contains("was not saved", lost.Message, StringComparison.Ordinal);
        Assert.Equal(string.Empty, lost.Projection);
        Assert.Equal(-1, lost.NodeId);
    }

    [Fact]
    public void MapFlushException_LeavesOtherErrorsAlone()
    {
        var sql = SqlExceptionFactory.Create(2, "timeout");
        var other = new InvalidOperationException("other");

        Assert.Same(sql, SqlCheckpointStore.MapFlushException(sql));
        Assert.Same(other, SqlCheckpointStore.MapFlushException(other));
    }

    private static class SqlExceptionFactory
    {
        internal static SqlException Create(int number, string message)
        {
            var error = CreateError(number, message);
            var collection = Activator.CreateInstance(typeof(SqlErrorCollection), nonPublic: true)
                ?? throw new InvalidOperationException("SqlErrorCollection has no private constructor.");
            var add = typeof(SqlErrorCollection).GetMethod("Add", BindingFlags.Instance | BindingFlags.NonPublic)
                ?? throw new InvalidOperationException("SqlErrorCollection.Add is missing.");
            add.Invoke(collection, [error]);
            var create = typeof(SqlException).GetMethods(BindingFlags.Static | BindingFlags.NonPublic)
                .First(method => method.Name == "CreateException" && method.GetParameters().Length == 2);
            return (SqlException)create.Invoke(null, [collection, "10.0.0"])!;
        }

        private static object CreateError(int number, string message)
        {
            var flags = BindingFlags.Instance | BindingFlags.NonPublic;
            var withException = typeof(SqlError).GetConstructor(
                flags,
                binder: null,
                [typeof(int), typeof(byte), typeof(byte), typeof(string), typeof(string), typeof(string), typeof(int), typeof(Exception)],
                modifiers: null);
            if (withException is not null)
            {
                return withException.Invoke([number, (byte)1, (byte)16, "server", message, "", 1, null]);
            }

            throw new InvalidOperationException("SqlError constructor was not found.");
        }
    }
}
