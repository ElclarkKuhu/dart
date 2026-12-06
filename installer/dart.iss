#ifndef MyAppVersion
  #define MyAppVersion "0.1.0"
#endif

#ifndef MySourceDir
  #define MySourceDir "..\dist\dart"
#endif

#ifndef MyOutputDir
  #define MyOutputDir "..\dist"
#endif

#ifndef MyOutputBaseFilename
  #define MyOutputBaseFilename "dart-setup-" + MyAppVersion + "-win64"
#endif

[Setup]
AppId={{8E3C9F1A-4D2B-4B7E-9A5C-2F6E1D8B3A4C}
AppName=Dart
AppVersion={#MyAppVersion}
AppVerName=Dart {#MyAppVersion}
AppPublisher=Dart Contributors
AppPublisherURL=https://github.com/ElclarkKuhu/dart
AppSupportURL=https://github.com/ElclarkKuhu/dart/issues
AppUpdatesURL=https://github.com/ElclarkKuhu/dart/releases
DefaultDirName={autopf}\Dart
DefaultGroupName=Dart
AllowNoIcons=yes
LicenseFile=..\LICENSE
OutputDir={#MyOutputDir}
OutputBaseFilename={#MyOutputBaseFilename}
SetupIconFile=..\crates\app\assets\dart.ico
UninstallDisplayIcon={app}\dart.exe
UninstallDisplayName=Dart Download Manager
Compression=lzma2/max
SolidCompression=yes
WizardStyle=modern
PrivilegesRequired=lowest
PrivilegesRequiredOverridesAllowed=dialog
ArchitecturesAllowed=x64compatible
ArchitecturesInstallIn64BitMode=x64compatible
ChangesEnvironment=yes
CloseApplications=yes
CloseApplicationsFilter=dart.exe,dart-native-host.exe
RestartApplications=no

[Languages]
Name: "english"; MessagesFile: "compiler:Default.isl"

[Tasks]
Name: "desktopicon"; Description: "{cm:CreateDesktopIcon}"; GroupDescription: "{cm:AdditionalIcons}"; Flags: unchecked
Name: "addtopath"; Description: "Add dart-cli to user PATH"; GroupDescription: "System integration:"
Name: "autostart"; Description: "Start Dart automatically when Windows starts"; GroupDescription: "System integration:"; Flags: unchecked

[Files]
Source: "{#MySourceDir}\dart.exe"; DestDir: "{app}"; Flags: ignoreversion
Source: "{#MySourceDir}\dart-cli.exe"; DestDir: "{app}"; Flags: ignoreversion
Source: "{#MySourceDir}\dart-native-host.exe"; DestDir: "{app}"; Flags: ignoreversion
Source: "{#MySourceDir}\LICENSE"; DestDir: "{app}"; Flags: ignoreversion
Source: "{#MySourceDir}\README.md"; DestDir: "{app}"; Flags: ignoreversion
Source: "{#MySourceDir}\extension\*"; DestDir: "{app}\extension"; Flags: ignoreversion recursesubdirs createallsubdirs

[Icons]
Name: "{group}\Dart"; Filename: "{app}\dart.exe"
Name: "{group}\Uninstall Dart"; Filename: "{uninstallexe}"
Name: "{autodesktop}\Dart"; Filename: "{app}\dart.exe"; Tasks: desktopicon

[Registry]
Root: HKCU; Subkey: "Software\Microsoft\Windows\CurrentVersion\Run"; ValueType: string; ValueName: "Dart"; ValueData: """{app}\dart.exe"" --background"; Flags: uninsdeletevalue; Tasks: autostart

[Run]
Filename: "{app}\dart-cli.exe"; Parameters: "install-host"; Flags: runhidden waituntilterminated; StatusMsg: "Registering Chromium Native Messaging host..."
Filename: "{app}\dart.exe"; Description: "{cm:LaunchProgram,Dart}"; Flags: nowait postinstall skipifsilent

[Code]
const
  EnvKey = 'Environment';

function NormalizePathSegment(const S: string): string;
begin
  Result := UpperCase(RemoveBackslashUnlessRoot(Trim(S)));
end;

procedure AddAppToUserPath(const AppDir: string);
var
  OrigPath, TargetNorm, Entry, Rest: string;
  SepPos: Integer;
begin
  TargetNorm := NormalizePathSegment(AppDir);
  if not RegQueryStringValue(HKEY_CURRENT_USER, EnvKey, 'Path', OrigPath) then
    OrigPath := '';

  Rest := OrigPath;
  while Rest <> '' do
  begin
    SepPos := Pos(';', Rest);
    if SepPos > 0 then
    begin
      Entry := Copy(Rest, 1, SepPos - 1);
      Delete(Rest, 1, SepPos);
    end
    else
    begin
      Entry := Rest;
      Rest := '';
    end;
    if NormalizePathSegment(Entry) = TargetNorm then
      Exit;
  end;

  if (OrigPath <> '') and (OrigPath[Length(OrigPath)] <> ';') then
    OrigPath := OrigPath + ';';
  OrigPath := OrigPath + AppDir;

  RegWriteExpandStringValue(HKEY_CURRENT_USER, EnvKey, 'Path', OrigPath);
end;

procedure RemoveAppFromUserPath(const AppDir: string);
var
  OrigPath, NewPath, TargetNorm, Entry, Rest: string;
  SepPos: Integer;
begin
  if not RegQueryStringValue(HKEY_CURRENT_USER, EnvKey, 'Path', OrigPath) then
    Exit;

  TargetNorm := NormalizePathSegment(AppDir);
  NewPath := '';
  Rest := OrigPath;
  while Rest <> '' do
  begin
    SepPos := Pos(';', Rest);
    if SepPos > 0 then
    begin
      Entry := Copy(Rest, 1, SepPos - 1);
      Delete(Rest, 1, SepPos);
    end
    else
    begin
      Entry := Rest;
      Rest := '';
    end;

    if (Trim(Entry) <> '') and (NormalizePathSegment(Entry) <> TargetNorm) then
    begin
      if NewPath <> '' then
        NewPath := NewPath + ';';
      NewPath := NewPath + Entry;
    end;
  end;

  if NewPath <> OrigPath then
    RegWriteExpandStringValue(HKEY_CURRENT_USER, EnvKey, 'Path', NewPath);
end;

procedure CurStepChanged(CurStep: TSetupStep);
begin
  if (CurStep = ssPostInstall) and WizardIsTaskSelected('addtopath') then
    AddAppToUserPath(ExpandConstant('{app}'));
end;

procedure CurUninstallStepChanged(CurUninstallStep: TUninstallStep);
begin
  if CurUninstallStep = usPostUninstall then
  begin
    RemoveAppFromUserPath(ExpandConstant('{app}'));
    RegDeleteKeyIncludingSubkeys(HKEY_CURRENT_USER, 'Software\Google\Chrome\NativeMessagingHosts\com.dart.host');
    RegDeleteKeyIncludingSubkeys(HKEY_CURRENT_USER, 'Software\Microsoft\Edge\NativeMessagingHosts\com.dart.host');
    RegDeleteKeyIncludingSubkeys(HKEY_CURRENT_USER, 'Software\BraveSoftware\Brave-Browser\NativeMessagingHosts\com.dart.host');
    RegDeleteKeyIncludingSubkeys(HKEY_CURRENT_USER, 'Software\Chromium\NativeMessagingHosts\com.dart.host');
    RegDeleteValue(HKEY_CURRENT_USER, 'Software\Microsoft\Windows\CurrentVersion\Run', 'Dart');
  end;
end;
