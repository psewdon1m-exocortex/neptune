using System.Net;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Neptune.Windows;
using Xunit;

namespace Neptune.Core.Tests;

public sealed class HyperionBridgeUpdateTests
{
    [Theory]
    [InlineData("neptune-v0.2.5", "neptune-windows")]
    [InlineData("hyperion-v0.3.0", "hyperion-windows")]
    [InlineData("hyperion-v1.2.3", "hyperion-windows")]
    [InlineData("hyperion-v0.2.5", null)]
    [InlineData("hyperion-v0.3.0-rc1", null)]
    [InlineData("hyperion-v00.3.0", null)]
    [InlineData("hyperion-v0.3.0.1", null)]
    [InlineData("unrelated-v9.0.0", null)]
    public void ReleaseTagSelectsOnlyKnownUnambiguousProduct(string tag, string? product)
        => Assert.Equal(product, WindowsUpdateIdentity.FromTag(tag, out _, out _)?.Product);

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task SignedFutureContractWorksWithRetainedOrCanonicalRegisterKeyAndPreviousMsi(bool hyperion, bool canonicalKey)
    {
        using var f = new Fixture(hyperion, canonicalKey);
        var release = await f.Service.CheckAsync(f.Connection, TestContext.Current.CancellationToken);
        Assert.NotNull(release);
        Assert.Equal(hyperion ? "hyperion-windows" : "neptune-windows", release.Product);
        Assert.Equal(hyperion ? "Hyperion.Windows.exe" : "Neptune.Windows.exe", release.Executable);
        Assert.Equal("per-user-msi", release.Packaging);
        Assert.Equal(new Version(0, 2, 5), release.PreviousInstaller?.Version);
        Assert.Equal(canonicalKey ? "repositories.hyperion.url" : "repositories.neptune.url", f.ResolvedKey);
        Assert.Single(f.Requests, path => path == "/api/v1/outdoor/resolve");
        Assert.DoesNotContain(f.Requests, path => path.Contains("register/snapshot", StringComparison.Ordinal));
    }

    [Theory]
    [InlineData("product")]
    [InlineData("schema")]
    [InlineData("executable")]
    [InlineData("health")]
    [InlineData("target_layout")]
    [InlineData("minimum_neptune_version")]
    [InlineData("signature")]
    public async Task EvenSignedWrongProductOrUnsafeTransitionIsRefused(string defect)
    {
        using var f = new Fixture(true, false, defect);
        await Assert.ThrowsAsync<InvalidDataException>(() => f.Service.CheckAsync(f.Connection, TestContext.Current.CancellationToken));
        Assert.DoesNotContain(f.Requests, path => path.EndsWith(".msi", StringComparison.Ordinal));
    }

    [Theory]
    [InlineData(HttpStatusCode.Unauthorized)]
    [InlineData(HttpStatusCode.Forbidden)]
    public async Task RevokedDiscoveryNeverFallsBackToAnotherKeyOrRepository(HttpStatusCode code)
    {
        using var f = new Fixture(true, false, status: code);
        var error = await Assert.ThrowsAsync<HttpRequestException>(() => f.Service.CheckAsync(f.Connection, TestContext.Current.CancellationToken));
        Assert.Equal(code, error.StatusCode); Assert.Single(f.Requests);
    }

    [Fact]
    public void HandoffKeepsExistingInstallDirectoryAndRejectsUnknownExecutable()
    {
        var target = Path.Combine(Path.GetTempPath(), "retained custom & install");
        var start = UpdateApplyMode.CreateRelaunchStartInfo(target, "retained", "Hyperion.Windows.exe");
        Assert.Equal(Path.Combine(target, "Hyperion.Windows.exe"), start.FileName);
        Assert.Equal(target, start.WorkingDirectory); Assert.False(start.UseShellExecute);
        Assert.Equal(new[] { "--profile", "retained" }, start.ArgumentList);
        Assert.Throws<InvalidDataException>(() => UpdateApplyMode.CreateRelaunchStartInfo(target, "retained", "../Hyperion.Windows.exe"));
        Assert.Throws<InvalidDataException>(() => WindowsUpdateIdentity.RequirePair("neptune-windows", "Hyperion.Windows.exe"));
    }

    private sealed class Fixture : HttpMessageHandler, IDisposable
    {
        private readonly string _directory = Path.Combine(Path.GetTempPath(), "neptune025-bridge-" + Guid.NewGuid().ToString("N"));
        private readonly RSA _key = RSA.Create(3072);
        private readonly Dictionary<string, byte[]> _responses = [];
        private readonly HttpStatusCode _status;
        public readonly List<string> Requests = [];
        public string? ResolvedKey { get; private set; }
        public WindowsUpdateService Service { get; }
        public WindowsConnection Connection { get; }
        public Fixture(bool hyperion, bool canonicalKey, string? defect = null, HttpStatusCode status = HttpStatusCode.OK)
        {
            Directory.CreateDirectory(_directory); _status = status;
            var trust = Path.Combine(_directory, "synthetic-unit-test-only.pem"); File.WriteAllText(trust, _key.ExportSubjectPublicKeyInfoPem());
            var version = hyperion ? "0.3.0" : "0.2.6";
            var family = hyperion ? "hyperion" : "neptune";
            object Asset(string name, string releaseVersion) => new { name, browser_download_url = "https://release.example.test/" + releaseVersion + "/" + name };
            object Release(string name, string releaseVersion) => new { tag_name = name + "-v" + releaseVersion, draft = false, prerelease = false,
                assets = new[] { Asset(name + "-windows-bundle.json", releaseVersion), Asset(name + "-windows-bundle.json.sig.json", releaseVersion), Asset(name + "-" + releaseVersion + ".msi", releaseVersion) } };
            _responses["/repos/owner/retained-repository/releases"] = JsonSerializer.SerializeToUtf8Bytes(new[] { Release(family, version), Release("neptune", "0.2.5") });
            Bundle(family, version, defect); Bundle("neptune", "0.2.5", null);
            var http = new HttpClient(this);
            Service = new(new WindowsProfileContext("synthetic", _directory, false), http, new Version(0, 2, 5), true, true, trust);
            Connection = new(new Uri("https://kernel.example.test"), "synthetic-no-secret", "synthetic-no-secret", "retained",
                canonicalKey ? WindowsKernelCredentialKind.HyperionOutdoorToken : WindowsKernelCredentialKind.NeptuneOutdoorToken);
        }
        private void Bundle(string family, string version, string? defect)
        {
            var transition = new Dictionary<string, string> { ["schema"] = "exocortex.neptune-hyperion.transition.v1", ["from_product"] = "neptune-windows", ["minimum_neptune_version"] = "0.2.5",
                ["executable"] = "Hyperion.Windows.exe", ["health"] = "legacy-profiles-readonly-v1", ["profile_layout"] = "neptune-v1", ["target_layout"] = "retain-install-directory" };
            if (defect is not null && transition.ContainsKey(defect)) transition[defect] = "unsafe";
            var bytes = JsonSerializer.SerializeToUtf8Bytes(new { schema = defect == "schema" ? "wrong" : "exocortex." + family + ".windows-bundle.v1",
                product = defect == "product" ? "unrelated-windows" : family + "-windows", runtime = "win-x64", version,
                compatibility = new { sync_protocol_min = 1, sync_protocol_max = 1, local_cycle_max = 7, client_evolution_max = 1 }, transition,
                variants = new[] { new { packaging = "per-user-msi", artifact = family + "-" + version + ".msi", sha256 = new string('a', 64), size = 123, url = "https://release.example.test/" + version + "/" + family + "-" + version + ".msi" } } });
            var signature = JsonSerializer.SerializeToUtf8Bytes(new { schema = "exocortex.release-signature.v1", algorithm = "RSA-PSS-SHA256",
                key_id = Convert.ToHexStringLower(SHA256.HashData(_key.ExportSubjectPublicKeyInfo())), signature = Convert.ToBase64String(_key.SignData(bytes, HashAlgorithmName.SHA256, RSASignaturePadding.Pss)) });
            if (defect == "signature") bytes[10] ^= 1;
            _responses["/" + version + "/" + family + "-windows-bundle.json"] = bytes;
            _responses["/" + version + "/" + family + "-windows-bundle.json.sig.json"] = signature;
        }
        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken ct)
        {
            var path = request.RequestUri!.AbsolutePath; Requests.Add(path);
            if (path == "/api/v1/outdoor/resolve")
            {
                if (_status != HttpStatusCode.OK) return new(_status);
                using var body = JsonDocument.Parse(await request.Content!.ReadAsStringAsync(ct));
                ResolvedKey = Assert.Single(body.RootElement.GetProperty("keys").EnumerateArray()).GetString();
                return new(HttpStatusCode.OK) { Content = new StringContent(JsonSerializer.Serialize(new { schema = "exocortex.register.resolution.v1", register_revision = "retained",
                    values = new Dictionary<string, object> { [ResolvedKey!] = new { secret = false, value = "https://github.com/owner/retained-repository" } } }), Encoding.UTF8, "application/json") };
            }
            return new(HttpStatusCode.OK) { Content = new ByteArrayContent(_responses[path]) };
        }
        public new void Dispose()
        {
            _key.Dispose(); base.Dispose();
            var full = Path.GetFullPath(_directory);
            if (!full.StartsWith(Path.GetFullPath(Path.GetTempPath()), StringComparison.OrdinalIgnoreCase) || !Path.GetFileName(full).StartsWith("neptune025-bridge-", StringComparison.Ordinal)) throw new IOException("Unexpected test fixture path.");
            Directory.Delete(full, recursive: true);
        }
    }
}
