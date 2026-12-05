using Neptune.Windows;
using Xunit;

namespace Neptune.Core.Tests;

public sealed class WindowsPreferencesTests
{
    [Fact]
    public void ViewPreferenceChangesRetainUnrecognizedFieldsAndRejectDamagedOriginal()
    {
        var directory = Path.Combine(Path.GetTempPath(), "neptune-preferences-forward-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(directory);
        var path = Path.Combine(directory, "preferences.json");
        try
        {
            File.WriteAllText(path, """{"Theme":"light","SynchronizationEnabled":false,"MinimumFreeDiskBytes":123,"SmallBatchMappings":["retained"],"FuturePolicy":{"mode":42}}""");
            var store = new WindowsPreferencesStore(directory);
            var current = store.ReadForUpdate();
            Assert.True(current.SynchronizeSaturnPalette);
            store.Write(current with { AutomaticVerification = false, VerificationIntervalMinutes = 5 });
            using var saved = System.Text.Json.JsonDocument.Parse(File.ReadAllBytes(path));
            Assert.Equal(42, saved.RootElement.GetProperty("FuturePolicy").GetProperty("mode").GetInt32());
            Assert.Equal(123, store.Read().MinimumFreeDiskBytes);
            Assert.Equal(new[] { "retained" }, store.Read().SmallBatchMappings);
            Assert.False(store.Read().AutomaticVerification);
            foreach (var invalid in new[] { "{bad-json", "{\"Theme\":\"future\"}", "{\"Theme\":\"dark\",\"VerificationIntervalMinutes\":0}" })
            {
                File.WriteAllText(path, invalid);
                Assert.ThrowsAny<Exception>(() => store.ReadForUpdate());
                Assert.Equal(invalid, File.ReadAllText(path));
            }
        }
        finally { Directory.Delete(directory, true); }
    }

    [Fact]
    public void PreferencesPersistThemeAndGlobalSynchronizationState()
    {
        var directory = Path.Combine(Path.GetTempPath(), "neptune-preferences-" + Guid.NewGuid().ToString("N"));
        try
        {
            var store = new WindowsPreferencesStore(directory);
            Assert.Equal(WindowsPreferences.Default, store.Read());

            var expected = new WindowsPreferences("light", false, false) { SmallBatchMappings = ["mapping-one", "mapping-two"], ProtectedSynchronizationEnabled = true };
            store.Write(expected);
            var actual = store.Read();
            Assert.Equal(expected with { SmallBatchMappings = actual.SmallBatchMappings }, actual);
            Assert.Equal(expected.SmallBatchMappings, actual.SmallBatchMappings);
        }
        finally
        {
            if (Directory.Exists(directory)) Directory.Delete(directory, true);
        }
    }

    [Fact]
    public void LegacyPreferencesKeepSaturnPaletteSynchronizationEnabled()
    {
        var directory = Path.Combine(Path.GetTempPath(), "neptune-preferences-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(directory);
        try
        {
            File.WriteAllText(Path.Combine(directory, "preferences.json"), """{"Theme":"light","SynchronizationEnabled":true}""");
            Assert.True(new WindowsPreferencesStore(directory).Read().SynchronizeSaturnPalette);
        }
        finally { Directory.Delete(directory, true); }
    }

    [Fact]
    public void InvalidPreferencesFallBackWithoutChangingFiles()
    {
        var directory = Path.Combine(Path.GetTempPath(), "neptune-preferences-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(directory);
        try
        {
            File.WriteAllText(Path.Combine(directory, "preferences.json"), "{not-json");
            Assert.Equal(WindowsPreferences.Default, new WindowsPreferencesStore(directory).Read());
        }
        finally { Directory.Delete(directory, true); }
    }

    [Fact]
    public void LegacyPreferencesRetainFortyGiBLocalDiskReserve()
    {
        var directory = Path.Combine(Path.GetTempPath(), "neptune-preferences-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(directory);
        try
        {
            File.WriteAllText(Path.Combine(directory, "preferences.json"), """{"Theme":"dark","SynchronizationEnabled":false,"SynchronizeSaturnPalette":false}""");
            var actual = new WindowsPreferencesStore(directory).Read();
            Assert.Equal(40L * 1024 * 1024 * 1024, actual.MinimumFreeDiskBytes);
            Assert.False(actual.SynchronizationEnabled);
            Assert.False(actual.SynchronizeSaturnPalette);
        }
        finally { Directory.Delete(directory, true); }
    }

    [Theory]
    [InlineData(0L)]
    [InlineData(1073741824L)]
    public void ExplicitDiskReserveRoundTripsWithoutChangingOtherPreferences(long reserve)
    {
        var directory = Path.Combine(Path.GetTempPath(), "neptune-preferences-" + Guid.NewGuid().ToString("N"));
        try
        {
            var store = new WindowsPreferencesStore(directory);
            store.Write(new("light", false, false) { MinimumFreeDiskBytes = reserve, SmallBatchMappings = ["mapping-one"] });
            var actual = store.Read();
            Assert.Equal(reserve, actual.MinimumFreeDiskBytes);
            Assert.Equal("light", actual.Theme);
            Assert.False(actual.SynchronizationEnabled);
            Assert.False(actual.SynchronizeSaturnPalette);
            Assert.Equal(["mapping-one"], actual.SmallBatchMappings);
        }
        finally { if (Directory.Exists(directory)) Directory.Delete(directory, true); }
    }

    [Fact]
    public void NegativeDiskReserveCannotCreateOrModifyPreferences()
    {
        var directory = Path.Combine(Path.GetTempPath(), "neptune-preferences-" + Guid.NewGuid().ToString("N"));
        Assert.Throws<ArgumentOutOfRangeException>(() => new WindowsPreferencesStore(directory).Write(WindowsPreferences.Default with { MinimumFreeDiskBytes = -1 }));
        Assert.False(Directory.Exists(directory));
    }

    [Fact]
    public void InvalidStoredReserveFallsBackWithoutReenablingPausedProfileOrRewritingFile()
    {
        var directory = Path.Combine(Path.GetTempPath(), "neptune-preferences-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(directory);
        try
        {
            var file = Path.Combine(directory, "preferences.json");
            const string original = """{"Theme":"light","SynchronizationEnabled":false,"SynchronizeSaturnPalette":false,"MinimumFreeDiskBytes":-1}""";
            File.WriteAllText(file, original);
            var actual = new WindowsPreferencesStore(directory).Read();
            Assert.Equal(WindowsPreferences.Default.MinimumFreeDiskBytes, actual.MinimumFreeDiskBytes);
            Assert.False(actual.SynchronizationEnabled);
            Assert.False(actual.SynchronizeSaturnPalette);
            Assert.Equal(original, File.ReadAllText(file));
        }
        finally { Directory.Delete(directory, true); }
    }

    [Fact]
    public void LocalDiskPolicyPreservesEveryNegotiatedTransportCeiling()
    {
        var negotiated = new WindowsCycleBudget(DataJobs: 2, LargeJobs: 1,
            SpoolBytes: 64L * 1024 * 1024, ProfileBytes: 512L * 1024 * 1024,
            MaximumNewFileBytes: 32L * 1024 * 1024);
        var preferences = WindowsPreferences.Default with { MinimumFreeDiskBytes = 1024L * 1024 * 1024 };
        var actual = preferences.ApplyLocalResourcePolicy(negotiated);
        Assert.Equal(negotiated with { MinimumFreeDiskBytes = preferences.MinimumFreeDiskBytes }, actual);
        Assert.Equal(40L * 1024 * 1024 * 1024, negotiated.MinimumFreeDiskBytes);
        Assert.Equal(negotiated, WindowsPreferences.Default.ApplyLocalResourcePolicy(negotiated));
        Assert.Throws<ArgumentOutOfRangeException>(() =>
            (preferences with { MinimumFreeDiskBytes = -1 }).ApplyLocalResourcePolicy(negotiated));
    }

    [Fact]
    public void ProtectedModeDefaultsOffForNewAndUnenrolledLegacyProfilesWithoutRewritingThem()
    {
        var directory = Path.Combine(Path.GetTempPath(), "neptune-protected-default-" + Guid.NewGuid().ToString("N"));
        try
        {
            var store = new WindowsPreferencesStore(directory);
            Assert.False(store.Read().ProtectedSynchronizationEnabled);
            Directory.CreateDirectory(Path.Combine(directory, "guarded-sync"));
            const string original = """{"Theme":"dark","SynchronizationEnabled":false,"MinimumFreeDiskBytes":123456,"FuturePolicy":{"mode":42}}""";
            var file = Path.Combine(directory, "preferences.json"); File.WriteAllText(file, original);
            Assert.False(store.ReadForUpdate().ProtectedSynchronizationEnabled);
            Assert.Equal(123456, store.Read().MinimumFreeDiskBytes);
            Assert.Equal(original, File.ReadAllText(file));
        }
        finally { if (Directory.Exists(directory)) Directory.Delete(directory, true); }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void RetainedProtectedStateKeepsLegacyOptInWithoutChangingPreferencesOrEvidence(bool hasPreferences)
    {
        var directory = Path.Combine(Path.GetTempPath(), "neptune-protected-migration-" + Guid.NewGuid().ToString("N"));
        try
        {
            var guarded = Path.Combine(directory, "guarded-sync"); Directory.CreateDirectory(guarded);
            var marker = Path.Combine(guarded, new string('a', 64) + ".json"); File.WriteAllText(marker, "retained enrollment evidence");
            const string original = """{"Theme":"light","SynchronizationEnabled":false,"MinimumFreeDiskBytes":123456}""";
            var file = Path.Combine(directory, "preferences.json"); if (hasPreferences) File.WriteAllText(file, original);
            var store = new WindowsPreferencesStore(directory); var preferences = store.ReadForUpdate();
            Assert.True(preferences.ProtectedSynchronizationEnabled);
            Assert.Equal(hasPreferences, File.Exists(file));
            if (hasPreferences) { Assert.False(preferences.SynchronizationEnabled); Assert.Equal(original, File.ReadAllText(file)); }
            store.Write(preferences with { ProtectedSynchronizationEnabled = false });
            Assert.False(store.ReadForUpdate().ProtectedSynchronizationEnabled);
            Assert.True(store.HasRetainedProtectedState());
            Assert.Equal("retained enrollment evidence", File.ReadAllText(marker));
            Assert.Equal(preferences.MinimumFreeDiskBytes, store.Read().MinimumFreeDiskBytes);
        }
        finally { if (Directory.Exists(directory)) Directory.Delete(directory, true); }
    }
}
