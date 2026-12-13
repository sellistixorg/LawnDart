using Microsoft.Extensions.Logging;

namespace LawnDart.Projections.Lightweight.SqlServer;

internal static partial class SqlProjectionLockLog
{
    [LoggerMessage(
        EventId = 1,
        Level = LogLevel.Warning,
        Message = "Two copies of projection {Projection} share node number {Node}. This copy is waiting. Give each copy its own node number.")]
    internal static partial void WaitingForNode(ILogger logger, string projection, int node);

    [LoggerMessage(
        EventId = 2,
        Level = LogLevel.Warning,
        Message = "Projection {Projection} node {Node} lost its lock. This copy will try to take the lead again.")]
    internal static partial void LockLost(ILogger logger, string projection, int node);

    [LoggerMessage(
        EventId = 3,
        Level = LogLevel.Debug,
        Message = "Projection {Projection} node {Node} acquired the runner lock at epoch {Epoch}.")]
    internal static partial void LockAcquired(ILogger logger, string projection, int node, long epoch);

    [LoggerMessage(
        EventId = 4,
        Level = LogLevel.Warning,
        Message = "Projection {Projection} node {Node} could not take the runner lock ({ErrorNumber}). This copy will try again.")]
    internal static partial void LockRetry(ILogger logger, string projection, int node, int errorNumber);
}
