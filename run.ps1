$utf8NoBom = New-Object System.Text.UTF8Encoding($false)
Get-ChildItem -Recurse -Filter *.java src\main\java | ForEach-Object {
  $text = [System.IO.File]::ReadAllText($_.FullName)
  [System.IO.File]::WriteAllText($_.FullName, $text, $utf8NoBom)
}

Remove-Item -Recurse -Force out, sources.txt -ErrorAction SilentlyContinue
$javaFiles = (Get-ChildItem -Recurse -Filter *.java src\main\java).FullName
javac --release 23 -d out $javaFiles
if ($LASTEXITCODE -eq 0) {
  java -cp out com.kvstore.api.Main
}