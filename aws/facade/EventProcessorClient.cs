using Amazon.S3;
using Amazon.S3.Model;
using Amazon.SQS;
using Amazon.SQS.Model;
using System;
using System.Text;
using System.IO;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Azure.Messaging.ServiceBus;
using Azure.EventHubs.Processor;
using Azure.EventHubs;
using Azure.Storage.Blobs;

namespace Azure.Messaging.EventHubs.Processor
{
    public class EventProcessorClient
    {
        private readonly AmazonSQSClient _sqsClient;
        private readonly AmazonS3Client _s3Client;
        private readonly string _queueUrl;
        private readonly string _bucketName;

        // Event Handlers
        public Func<ProcessEventArgs, Task>? ProcessEventAsync { get; set; }
        public Func<ProcessErrorEventArgs, Task>? ProcessErrorAsync { get; set; }

        public EventProcessorClient(BlobContainerClient checkpointStore,
                                    string consumerGroup,
                                    string connectionString,
                                    string eventHubName): this(GetValueByName(connectionString, "AWS_ACCESS_KEY"), GetValueByName(connectionString, "AWS_SECRET_KEY"), GetValueByName(connectionString, "REGION"), GetValueByName(connectionString, "SQS_QUEUE_URL"), checkpointStore.BucketName)
        {
        }

        public EventProcessorClient(string awsAccessKey, string awsSecretKey, string region, string queueUrl, string bucketName)
        {
            var sqsConfig = new AmazonSQSConfig { RegionEndpoint = Amazon.RegionEndpoint.GetBySystemName(region) };
            _sqsClient = new AmazonSQSClient(awsAccessKey, awsSecretKey, sqsConfig);

            var s3Config = new AmazonS3Config { RegionEndpoint = Amazon.RegionEndpoint.GetBySystemName(region) };
            _s3Client = new AmazonS3Client(awsAccessKey, awsSecretKey, s3Config);

            _queueUrl = queueUrl;
            _bucketName = bucketName;
        }

        public async Task StartProcessingAsync(CancellationToken cancellationToken)
        {
            if (ProcessEventAsync == null)
                throw new InvalidOperationException("ProcessEventAsync handler must be set before starting processing.");
            if (ProcessErrorAsync == null)
                throw new InvalidOperationException("ProcessErrorAsync handler must be set before starting processing.");

            while (!cancellationToken.IsCancellationRequested)
            {
                try
                {
                    var request = new ReceiveMessageRequest
                    {
                        QueueUrl = _queueUrl,
                        MaxNumberOfMessages = 10,
                        WaitTimeSeconds = 10
                    };

                    var response = await _sqsClient.ReceiveMessageAsync(request, cancellationToken);

                    foreach (var message in response.Messages)
                    {
                        try
                        {
                            // Invoke the ProcessEventAsync handler for each message
                            //var context = new ProcessorPartitionContext(FullyQualifiedNamespace, EventHubName, ConsumerGroup, partition.PartitionId, () => ReadLastEnqueuedEventProperties(partition.PartitionId));
                            var context = new PartitionContext
                            {
                                PartitionId = "0"
                            };

                            // Step 1: Convert the string to a byte array
                            byte[] byteArray = Encoding.UTF8.GetBytes(message.Body);
                            ArraySegment<byte> segment = new ArraySegment<byte>(byteArray);

                            var eventData = new EventData
                            {
                                Body = segment
                            };

                            var eventArgs = new ProcessEventArgs(context, eventData, updateToken => UpdateCheckpointAsync(context.PartitionId, ""), cancellationToken);
                            await ProcessEventAsync(eventArgs);

                            // Optionally delete the message after successful processing
                            await _sqsClient.DeleteMessageAsync(_queueUrl, message.ReceiptHandle);
                        }
                        catch (Exception ex)
                        {
                            // Invoke the ProcessErrorAsync handler for individual message errors
                            var argsEx = new ProcessErrorEventArgs
                            {
                                Exception = ex
                            };
                            await ProcessErrorAsync(argsEx);
                        }
                    }
                }
                catch (Exception ex)
                {
                    // Invoke the ProcessErrorAsync handler for general errors in message fetching
                    var argsEx = new ProcessErrorEventArgs
                    {
                        Exception = ex
                    };
                    await ProcessErrorAsync(argsEx);
                }
            }
        }

        public async Task UpdateCheckpointAsync(string partitionId, string offset)
        {
            var checkpoint = new Checkpoint
            {
                PartitionId = partitionId,
                Offset = offset
            };

            var json = JsonSerializer.Serialize(checkpoint);

            var putRequest = new PutObjectRequest
            {
                BucketName = _bucketName,
                Key = $"checkpoints/{partitionId}.json",
                ContentBody = json,
                ContentType = "application/json"
            };

            await _s3Client.PutObjectAsync(putRequest);
        }

        public async Task<Checkpoint> GetCheckpointAsync(string partitionId)
        {
            var getRequest = new GetObjectRequest
            {
                BucketName = _bucketName,
                Key = $"checkpoints/{partitionId}.json"
            };

            try
            {
                var response = await _s3Client.GetObjectAsync(getRequest);

                using var reader = new StreamReader(response.ResponseStream);
                var json = await reader.ReadToEndAsync();

                return JsonSerializer.Deserialize<Checkpoint>(json);
            }
            catch (AmazonS3Exception ex) when (ex.StatusCode == System.Net.HttpStatusCode.NotFound)
            {
                // No checkpoint exists
                return null;
            }
        }

        /// <summary>
        ///   Signals the <see cref="EventProcessorClient" /> to stop processing events.  Should this method be called while the processor
        ///   is not running, no action is taken.
        /// </summary>
        ///
        /// <param name="cancellationToken">A <see cref="CancellationToken" /> instance to signal the request to cancel the stop operation.  If the operation is successfully canceled, the <see cref="EventProcessorClient" /> will keep running.</param>
        ///
        /// <remarks>
        ///   When stopping, the processor will update the ownership of partitions that it was responsible for processing and clean up network resources used for communication with
        ///   the Event Hubs service.  As a result, this method will perform network I/O and may need to wait for partition reads that were active to complete.
        ///
        ///   <para>Due to service calls and network latency, an invocation of this method may take slightly longer than the specified <see cref="EventProcessorClientOptions.MaximumWaitTime" /> or
        ///   if the wait time was not configured, the duration of the <see cref="EventHubsRetryOptions.TryTimeout" /> of the configured retry policy.</para>
        /// </remarks>
        ///
        public Task StopProcessingAsync(CancellationToken cancellationToken = default)
        {
            return Task.CompletedTask;
        }

        private static string GetValueByName(string input, string paramName)
        {
            // Split the input string into individual "name=value" pairs
            var pairs = input.Split(';');
            
            foreach (var pair in pairs)
            {
                var keyValue = pair.Split('=');
                
                if (keyValue.Length == 2)
                {
                    // Compare the parameter name case-insensitively
                    if (keyValue[0].Trim().Equals(paramName, StringComparison.OrdinalIgnoreCase))
                    {
                        return keyValue[1].Trim();  // Return the value, after trimming any extra spaces
                    }
                }
            }

            // No value found
            return "";
        }

        public class Checkpoint
        {
            public string? PartitionId { get; set; }
            public string? Offset { get; set; }
        }
    }
}
