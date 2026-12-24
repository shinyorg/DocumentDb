using System.Net.Security;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using Shiny.DocumentDb.DocumentDb;
using Xunit;

namespace Shiny.DocumentDb.Tests.DocumentDb;

/// <summary>
/// Amazon DocumentDB connection behaviour that needs no server: the TLS validation callback against a custom
/// CA bundle, and the update-pipeline capability flag.
/// </summary>
public class DocumentDbConnectionTests
{
    static (X509Certificate2 Ca, X509Certificate2 Leaf) CreateChain(string host)
    {
        using var caKey = RSA.Create(2048);
        var caReq = new CertificateRequest("CN=Test Root CA", caKey, HashAlgorithmName.SHA256, RSASignaturePadding.Pkcs1);
        caReq.CertificateExtensions.Add(new X509BasicConstraintsExtension(true, false, 0, true));
        caReq.CertificateExtensions.Add(new X509KeyUsageExtension(X509KeyUsageFlags.KeyCertSign | X509KeyUsageFlags.CrlSign, true));
        var ca = caReq.CreateSelfSigned(DateTimeOffset.UtcNow.AddDays(-1), DateTimeOffset.UtcNow.AddDays(30));

        using var leafKey = RSA.Create(2048);
        var leafReq = new CertificateRequest($"CN={host}", leafKey, HashAlgorithmName.SHA256, RSASignaturePadding.Pkcs1);
        leafReq.CertificateExtensions.Add(new X509BasicConstraintsExtension(false, false, 0, false));
        var leaf = leafReq.Create(ca, DateTimeOffset.UtcNow.AddHours(-1), DateTimeOffset.UtcNow.AddDays(10), [1, 2, 3, 4]);
        return (ca, leaf);
    }

    [Fact]
    public void Tls_NoErrors_Accepts()
    {
        var (ca, leaf) = CreateChain("db.example.com");
        Assert.True(DocumentDbDocumentStore.ValidateServerCertificate([ca], leaf, SslPolicyErrors.None));
    }

    [Fact]
    public void Tls_ChainErrorOnly_TrustedByBundle_Accepts()
    {
        var (ca, leaf) = CreateChain("db.example.com");
        Assert.True(DocumentDbDocumentStore.ValidateServerCertificate([ca], leaf, SslPolicyErrors.RemoteCertificateChainErrors));
    }

    [Fact]
    public void Tls_ChainErrorOnly_UntrustedBundle_Rejects()
    {
        var (_, leaf) = CreateChain("db.example.com");
        var (otherCa, _) = CreateChain("other");
        Assert.False(DocumentDbDocumentStore.ValidateServerCertificate([otherCa], leaf, SslPolicyErrors.RemoteCertificateChainErrors));
    }

    [Fact]
    public void Tls_ChainErrorAndNameMismatch_Rejects_EvenWhenBundleTrustsChain()
    {
        var (ca, leaf) = CreateChain("db.example.com");
        Assert.False(DocumentDbDocumentStore.ValidateServerCertificate(
            [ca], leaf, SslPolicyErrors.RemoteCertificateChainErrors | SslPolicyErrors.RemoteCertificateNameMismatch));
    }

    [Fact]
    public void Tls_NameMismatchOnly_Rejects()
    {
        var (ca, leaf) = CreateChain("db.example.com");
        Assert.False(DocumentDbDocumentStore.ValidateServerCertificate([ca], leaf, SslPolicyErrors.RemoteCertificateNameMismatch));
    }

    [Fact]
    public void Tls_CertificateNotAvailable_Rejects()
    {
        var (ca, _) = CreateChain("db.example.com");
        Assert.False(DocumentDbDocumentStore.ValidateServerCertificate(
            [ca], null, SslPolicyErrors.RemoteCertificateChainErrors | SslPolicyErrors.RemoteCertificateNotAvailable));
    }

    sealed class PipelineProbe(DocumentDbDocumentStoreOptions options) : DocumentDbDocumentStore(options)
    {
        public bool Pipeline => this.SupportsUpdatePipeline;
    }

    [Fact]
    public void UpdatePipeline_IsOff()
    {
        using var store = new PipelineProbe(new DocumentDbDocumentStoreOptions
        {
            ConnectionString = "mongodb://localhost:27017",
            DatabaseName = "test",
            UseTls = false
        });
        Assert.False(store.Pipeline);
    }
}
