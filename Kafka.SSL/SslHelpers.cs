using System.Net.Security;
using System.Net.Sockets;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Text;

namespace Kafka.SSL;

public static class SslHelpers
{
    /// <summary>
    /// Retrieves the CA certificate chain in PEM format for specified TCP endpoints.
    /// </summary>
    /// <param name="url">The URL(s) of the TCP endpoint(s) in the format "host:port". 
    /// Multiple URLs can be provided as comma-separated values.</param>
    /// <returns>A string containing all CA certificates in PEM format.</returns>
    /// <exception cref="ArgumentException">Thrown when the URL format is invalid or port is out of range.</exception>
    /// <exception cref="SocketException">Thrown when unable to connect to the specified host and port.</exception>
    public static async Task<string> GetCaCertificatesInPemFormatAsync(string url)
    {
        if (string.IsNullOrWhiteSpace(url))
        {
            throw new ArgumentException("URL cannot be null or empty.", nameof(url));
        }

        var hostEntries = url.Split(',').Select(h => h.Trim()).ToList();
        var allCaCertsInPemFormat = new StringBuilder();

        foreach (var hostEntry in hostEntries)
        {
            var parts = hostEntry.Split(":");

            if (parts.Length != 2)
            {
                throw new ArgumentException($"Invalid URL format: '{hostEntry}'. Expected format is 'host:port'.", nameof(url));
            }

            var host = parts[0];
            var portString = parts[1];

            if (!int.TryParse(portString, out var port) || port < 1 || port > 65535)
            {
                throw new ArgumentException($"Invalid port number: '{portString}'. Port must be between 1 and 65535.", nameof(url));
            }

            using var tcpClient = new TcpClient();
            await tcpClient.ConnectAsync(host, port);

            await using var sslStream = new SslStream(
                tcpClient.GetStream(),
                leaveInnerStreamOpen: false,
                (_, certificate, chain, _) =>
                {
                    if (certificate == null || chain == null || chain.ChainElements.Count == 0)
                        return true;

                    var serverCert = new X509Certificate2(certificate);

                    foreach (var chainElement in chain.ChainElements)
                    {
                        // Skip leaf certificate (server certificate)
                        if (chainElement.Certificate.Thumbprint == serverCert.Thumbprint)
                            continue;

                        var pem = PemEncoding.Write(
                            "CERTIFICATE",
                            chainElement.Certificate.RawData
                        );

                        allCaCertsInPemFormat.AppendLine(new string(pem));
                    }

                    return true; // Do NOT block a handshake
                }
            );

            // This triggers the TLS handshake
            await sslStream.AuthenticateAsClientAsync(host);
        }

        return allCaCertsInPemFormat.ToString();
    }
}