using Amazon.SQS;
using Amazon.SQS.Model;
using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;

namespace Azure.Messaging.EventHubs.Consumer
{
    public class EventHubConsumerClient : IDisposable
    {
        private readonly AmazonSQSClient _sqsClient;
        private readonly string _queueUrl;

        public const string DefaultConsumerGroupName = "default-consumer-group";

        public EventHubConsumerClient(string awsAccessKey, string awsSecretKey, string region, string queueUrl)
        {
            var config = new AmazonSQSConfig { RegionEndpoint = Amazon.RegionEndpoint.GetBySystemName(region) };
            _sqsClient = new AmazonSQSClient(awsAccessKey, awsSecretKey, config);
            _queueUrl = queueUrl;
        }

        public async Task<IEnumerable<string>> ReceiveMessagesAsync(int maxMessages, CancellationToken cancellationToken)
        {
            var request = new ReceiveMessageRequest
            {
                QueueUrl = _queueUrl,
                MaxNumberOfMessages = maxMessages,
                WaitTimeSeconds = 10
            };

            var response = await _sqsClient.ReceiveMessageAsync(request, cancellationToken);

            var messages = new List<string>();
            foreach (var message in response.Messages)
            {
                messages.Add(message.Body);
                await _sqsClient.DeleteMessageAsync(_queueUrl, message.ReceiptHandle);
            }

            return messages;
        }

        public void Dispose()
        {
            _sqsClient?.Dispose();
        }
    }
}