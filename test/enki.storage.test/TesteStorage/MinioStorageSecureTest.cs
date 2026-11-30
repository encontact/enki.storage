using System;
using System.Threading.Tasks;
using enki.storage.Interface;
using enki.storage.Model;
using Xunit;
namespace enki.storage.integration.test.TesteStorage
{
    /// <summary>
    /// A URL pré-assinada é montada e assinada localmente pelo SDK, sem chamada ao servidor, então o
    /// esquema pode ser verificado sem container: com Secure o endereço sai em https, sem Secure em http.
    /// </summary>
    public class MinioStorageSecureTest
    {
        private const string Endpoint = "storage.example.test:9000";
        [Theory]
        [InlineData(true, "https")]
        [InlineData(false, "http")]
        public async Task PresignedUrlMustUseTheSchemeOfTheSecureConfiguration(bool secure, string expectedScheme)
        {
            var client = new MinioStorage(new StorageConfigTest
            {
                EndPoint = Endpoint,
                AccessKey = "accesskey",
                SecretKey = "secretkey",
                Region = "us-east-1",
                Secure = secure,
                DefaultBucket = "test-bucket"
            });
            client.Connect();
            var getUrl = await client.PresignedGetObjectAsync("test-bucket", "test/file.txt", 60);
            var putUrl = await client.PresignedPutObjectAsync("test-bucket", "test/file.txt", 60);
            Assert.Equal(expectedScheme, new Uri(getUrl).Scheme);
            Assert.Equal(expectedScheme, new Uri(putUrl).Scheme);
            Assert.Equal(Endpoint, new Uri(getUrl).Authority);
            Assert.Equal(Endpoint, new Uri(putUrl).Authority);
        }
    }
}
