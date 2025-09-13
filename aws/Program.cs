using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Azure.Messaging.EventHubs;
using Azure.Messaging.EventHubs.Consumer;
using Azure.Messaging.EventHubs.Processor;
using Azure.Storage.Blobs;

namespace EventHubSubscriber
{
    class Program
    {
        // Constants for Event Hub connection
        //private const string EventHubConnectionString = "Endpoint=sb://<servicebus>>;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=<key>>;EntityPath=codemigrationhub";
        private const string EventHubConnectionString = "AWS_ACCESS_KEY=<access key>;AWS_SECRET_KEY=<secret key>;REGION=us-east-1;SQS_QUEUE_URL=<SQS URL>";

        private const string EventHubName = "codemigrationhub";
        private const string ConsumerGroup = EventHubConsumerClient.DefaultConsumerGroupName;
        //private const string BlobStorageConnectionString = "DefaultEndpointsProtocol=https;AccountName=<account name>;AccountKey=<account key>;EndpointSuffix=core.windows.net";
        private const string BlobStorageConnectionString = "AWS_ACCESS_KEY=<access key>;AWS_SECRET_KEY=<secret key>;REGION=us-east-1";
        //private const string BlobContainerName = "codemigrationcontainer";
        private const string BlobContainerName = "codemigrationbucket";

        // Shared queue for messages
        private static readonly BlockingCollection<(string Topic, string Message)> MessageQueue = new BlockingCollection<(string, string)>();

        private static CancellationTokenSource? _cts;

        static async Task Main(string[] args)
        {
            Console.WriteLine("Starting EventHub Subscriber...");

            _cts = new CancellationTokenSource();

            // Handle Ctrl+C to shut down gracefully
            Console.CancelKeyPress += (sender, eventArgs) =>
            {
                Console.WriteLine("Shutdown signal received...");
                eventArgs.Cancel = true;
                _cts.Cancel();
            };

            // Start listener and processor threads
            var listenerTask = Task.Run(() => ListenerThread(_cts.Token));
            var processorTask = Task.Run(() => ProcessorThread(_cts.Token));

            try
            {
                await Task.WhenAll(listenerTask, processorTask);
            }
            catch (OperationCanceledException)
            {
                Console.WriteLine("Application shutting down...");
            }
            finally
            {
                _cts.Dispose();
                MessageQueue.CompleteAdding();
            }
        }

        private static async Task ListenerThread(CancellationToken cancellationToken)
        {
            Console.WriteLine("Listener thread started.");

            // Azure Code: Create BlobContainerClient for storing checkpoints
            var blobContainerClient = new BlobContainerClient(BlobStorageConnectionString, BlobContainerName);

            // Create EventProcessorClient
            var processor = new EventProcessorClient(
                blobContainerClient,
                ConsumerGroup,
                EventHubConnectionString,
                EventHubName
            );

            processor.ProcessEventAsync += async args =>
            {
                cancellationToken.ThrowIfCancellationRequested();

                // Process message
                var message = Encoding.UTF8.GetString(args.Data.Body.ToArray());
                var topic = args.Partition.PartitionId; // Example: using partition ID as topic
                Console.WriteLine($"Received message on topic {topic}: {message}");

                // Add to the shared queue
                MessageQueue.Add((topic, message), cancellationToken);

                // Update checkpoint after processing
                await args.UpdateCheckpointAsync(cancellationToken);
            };

            processor.ProcessErrorAsync += args =>
            {
                Console.WriteLine($"Error in listener: {args.Exception.Message}");
                return Task.CompletedTask;
            };

            try
            {
                // Start the processor
                await processor.StartProcessingAsync(cancellationToken);

                // Keep the listener running until cancellation is requested
                while (!cancellationToken.IsCancellationRequested)
                {
                    await Task.Delay(100, cancellationToken); // Avoid busy-waiting
                }

                // Stop the processor
                await processor.StopProcessingAsync(cancellationToken);
            }
            catch (OperationCanceledException)
            {
                Console.WriteLine("Listener thread stopping...");
            }
            catch (Exception ex)
            {
                Console.WriteLine($"Unexpected error in listener thread: {ex.Message}");
            }
        }


        private static void ProcessorThread(CancellationToken cancellationToken)
        {
            Console.WriteLine("Processor thread started.");

            try
            {
                while (!cancellationToken.IsCancellationRequested || !MessageQueue.IsCompleted)
                {
                    if (MessageQueue.TryTake(out var item, 100, cancellationToken))
                    {
                        var (topic, message) = item;
                        Console.WriteLine($"Processing message from topic {topic}: {message}");
                    }
                }
            }
            catch (OperationCanceledException)
            {
                Console.WriteLine("Processor thread stopping...");
            }
        }
    }
}
