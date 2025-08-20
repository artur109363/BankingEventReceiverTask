using System.Text.Json;
using Microsoft.EntityFrameworkCore;
using Polly;
using Polly.Retry;

namespace BankingApi.EventReceiver
{
    public class MessageWorker
    {
        private readonly IServiceBusReceiver _serviceBusReceiver;
        private readonly IDbContextFactory<BankingApiDbContext> _dbContextFactory;
        private readonly AsyncRetryPolicy _transientExceptionPolicy;

        public MessageWorker(IServiceBusReceiver serviceBusReceiver, IDbContextFactory<BankingApiDbContext> dbContextFactory)
        {
            _serviceBusReceiver = serviceBusReceiver;
            _dbContextFactory = dbContextFactory;

            // Define an exponential backoff retry policy for transient database errors.
            _transientExceptionPolicy = Policy
                .Handle<DbUpdateException>()
                .WaitAndRetryAsync(new[]
                {
                    TimeSpan.FromSeconds(5),
                    TimeSpan.FromSeconds(25),
                    TimeSpan.FromSeconds(125)
                });
        }

        public async Task Start(CancellationToken cancellationToken = default)
        {
            while (!cancellationToken.IsCancellationRequested)
            {
                try
                {
                    var message = await _serviceBusReceiver.Peek();

                    if (message == null)
                    {
                        await Task.Delay(TimeSpan.FromSeconds(10), cancellationToken);
                        continue;
                    }

                    await ProcessMessage(message);
                }
                catch (Exception ex)
                {
                    Console.WriteLine($"An unexpected error occurred: {ex.Message}");
                    await Task.Delay(TimeSpan.FromSeconds(10), cancellationToken);
                }
            }
        }

        private async Task ProcessMessage(EventMessage message)
        {
            try
            {
                if (string.IsNullOrWhiteSpace(message.MessageBody))
                {
                    // If the message body is empty, it's invalid. Move to dead-letter.
                    await _serviceBusReceiver.MoveToDeadLetter(message);
                    return;
                }

                var transaction = JsonSerializer.Deserialize<TransactionMessage>(message.MessageBody);

                if (transaction == null)
                {
                    await _serviceBusReceiver.MoveToDeadLetter(message);
                    return;
                }

                // Non-transient failure: Message type is not 'Credit' or 'Debit'.
                if (transaction.MessageType != "Credit" && transaction.MessageType != "Debit")
                {
                    await _serviceBusReceiver.MoveToDeadLetter(message);
                    return;
                }
                
                // Use the retry policy to execute the database transaction.
                await _transientExceptionPolicy.ExecuteAsync(async () =>
                {
                    await using var dbContext = await _dbContextFactory.CreateDbContextAsync();
                    await using var dbTransaction = await dbContext.Database.BeginTransactionAsync();

                    // Idempotency check: See if we have already processed this message.
                    var alreadyProcessed = await dbContext.ProcessedMessages.AnyAsync(pm => pm.Id == transaction.Id);
                    if (alreadyProcessed)
                    {
                        // If already processed, complete the message and do nothing more.
                        await _serviceBusReceiver.Complete(message);
                        await dbTransaction.CommitAsync();
                        return;
                    }

                    var account = await dbContext.BankAccounts.FindAsync(transaction.BankAccountId);
                    if (account == null)
                    {
                        await _serviceBusReceiver.MoveToDeadLetter(message);
                        await dbTransaction.RollbackAsync();
                        return;
                    }

                    if (transaction.MessageType == "Credit")
                    {
                        account.Balance += transaction.Amount;
                    }
                    else
                    {
                        account.Balance -= transaction.Amount;
                    }

                    // Mark this message as processed.
                    dbContext.ProcessedMessages.Add(new ProcessedMessage { Id = transaction.Id, ProcessedAt = DateTime.UtcNow });

                    await dbContext.SaveChangesAsync();

                    // If everything in the database is successful, complete the message on the service bus.
                    await _serviceBusReceiver.Complete(message);

                    // And commit the database transaction.
                    await dbTransaction.CommitAsync();
                });
            }
            catch (JsonException)
            {
                await _serviceBusReceiver.MoveToDeadLetter(message);
            }
            catch (Exception)
            {
                await _serviceBusReceiver.Abandon(message);
            }
        }
    }
}