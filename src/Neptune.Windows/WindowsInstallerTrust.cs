using System.Runtime.InteropServices;
using System.Text;

namespace Neptune.Windows;

internal static class WindowsInstallerTrust
{
    internal const string UpgradeCode = "{D75C847C-C5AA-5E77-BC1F-24495C372245}";
    internal static void RequireIdentity(string file, string version, string product)
    {
        if (!OperatingSystem.IsWindows()) throw new PlatformNotSupportedException();
        var name = product switch { "neptune-windows" => "Neptune Windows", "hyperion-windows" => "Hyperion Windows", _ => throw new InvalidDataException("Unknown MSI product.") };
        if (!string.Equals(ReadProperty(file, "UpgradeCode"), UpgradeCode, StringComparison.OrdinalIgnoreCase)
            || ReadProperty(file, "ProductVersion") != version || ReadProperty(file, "ProductName") != name)
            throw new InvalidDataException("Signed MSI upgrade family, product or version does not match the selected release.");
    }
    private static string ReadProperty(string file, string property)
    {
        if (MsiOpenDatabase(Path.GetFullPath(file), IntPtr.Zero, out var database) != 0) throw new InvalidDataException("Cannot inspect MSI identity read-only.");
        try
        {
            if (MsiDatabaseOpenView(database, $"SELECT `Value` FROM `Property` WHERE `Property` = '{property}'", out var view) != 0) throw new InvalidDataException("MSI identity property is unavailable.");
            try
            {
                if (MsiViewExecute(view, 0) != 0 || MsiViewFetch(view, out var record) != 0) throw new InvalidDataException("MSI identity property is missing.");
                try
                {
                    var value = new StringBuilder(4097); uint length = 4096;
                    if (MsiRecordGetString(record, 1, value, ref length) != 0) throw new InvalidDataException("MSI identity property exceeds its bound.");
                    return value.ToString();
                }
                finally { _ = MsiCloseHandle(record); }
            }
            finally { _ = MsiCloseHandle(view); }
        }
        finally { _ = MsiCloseHandle(database); }
    }
    [DllImport("msi.dll", EntryPoint="MsiOpenDatabaseW", CharSet=CharSet.Unicode, ExactSpelling=true)]
    private static extern uint MsiOpenDatabase(string path, IntPtr persist, out uint database);
    [DllImport("msi.dll", EntryPoint="MsiDatabaseOpenViewW", CharSet=CharSet.Unicode, ExactSpelling=true)]
    private static extern uint MsiDatabaseOpenView(uint database, string query, out uint view);
    [DllImport("msi.dll", ExactSpelling=true)]
    private static extern uint MsiViewExecute(uint view, uint record);
    [DllImport("msi.dll", ExactSpelling=true)]
    private static extern uint MsiViewFetch(uint view, out uint record);
    [DllImport("msi.dll", EntryPoint="MsiRecordGetStringW", CharSet=CharSet.Unicode, ExactSpelling=true)]
    private static extern uint MsiRecordGetString(uint record, uint field, StringBuilder value, ref uint length);
    [DllImport("msi.dll", ExactSpelling=true)]
    private static extern uint MsiCloseHandle(uint handle);
    // OS Authenticode verification is independent from the signed bundle hash.
    internal static void RequireTrusted(string file)
    {
        if(!OperatingSystem.IsWindows())throw new PlatformNotSupportedException();
        var info=new FileInfoData{Size=(uint)Marshal.SizeOf<FileInfoData>(),Path=Path.GetFullPath(file),File=IntPtr.Zero,Subject=IntPtr.Zero};
        var pointer=Marshal.AllocHGlobal(Marshal.SizeOf<FileInfoData>());
        try
        {
            Marshal.StructureToPtr(info,pointer,false);
            var data=new TrustData{Size=(uint)Marshal.SizeOf<TrustData>(),Ui=2,Revocation=1,Choice=1,File=pointer,StateAction=1,Flags=0x80,Policy=IntPtr.Zero,Sip=IntPtr.Zero,State=IntPtr.Zero,Url=IntPtr.Zero,UiContext=0,SignatureSettings=IntPtr.Zero};
            var action=new Guid("00aac56b-cd44-11d0-8cc2-00c04fc295ee");
            try{if(WinVerifyTrust(new IntPtr(-1),ref action,ref data)!=0)throw new InvalidDataException("Windows rejected the installer Authenticode signature or certificate trust.");}
            finally{data.StateAction=2;_=WinVerifyTrust(new IntPtr(-1),ref action,ref data);}
        }
        finally{Marshal.DestroyStructure<FileInfoData>(pointer);Marshal.FreeHGlobal(pointer);}
    }
    [StructLayout(LayoutKind.Sequential,CharSet=CharSet.Unicode)]
    private struct FileInfoData{internal uint Size;[MarshalAs(UnmanagedType.LPWStr)]internal string Path;internal IntPtr File,Subject;}
    [StructLayout(LayoutKind.Sequential)]
    private struct TrustData{internal uint Size;internal IntPtr Policy,Sip;internal uint Ui,Revocation,Choice;internal IntPtr File;internal uint StateAction;internal IntPtr State,Url;internal uint Flags,UiContext;internal IntPtr SignatureSettings;}
    [DllImport("wintrust.dll",ExactSpelling=true,PreserveSig=true)]
    private static extern int WinVerifyTrust(IntPtr window,ref Guid action,ref TrustData data);
}
