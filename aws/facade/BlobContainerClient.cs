using Amazon.S3;
using Amazon.S3.Model;
using System.IO;
using System.Runtime.InteropServices.Swift;
using System.Threading.Tasks;

namespace Azure.Storage.Blobs
{
    public class BlobContainerClient
    {
        private readonly AmazonS3Client _s3Client;
        public string BucketName {get;}

        public BlobContainerClient(string connectionString, string blobContainerName): this(GetValueByName(connectionString, "AWS_ACCESS_KEY"), GetValueByName(connectionString, "AWS_SECRET_KEY"), GetValueByName(connectionString, "REGION"), blobContainerName)
        {
        }

        public BlobContainerClient(string awsAccessKey, string awsSecretKey, string region, string bucketName)
        {
            var config = new AmazonS3Config { RegionEndpoint = Amazon.RegionEndpoint.GetBySystemName(region) };
            _s3Client = new AmazonS3Client(awsAccessKey, awsSecretKey, config);
            BucketName = bucketName;
        }

        public async Task UploadBlobAsync(string blobName, Stream content)
        {
            var request = new PutObjectRequest
            {
                BucketName = BucketName,
                Key = blobName,
                InputStream = content
            };

            await _s3Client.PutObjectAsync(request);
        }

        public async Task<Stream> DownloadBlobAsync(string blobName)
        {
            var response = await _s3Client.GetObjectAsync(BucketName, blobName);
            return response.ResponseStream;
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

    }
}
