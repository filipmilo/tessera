on open location requestURL
    if requestURL starts with "magnet:" then my openInTerminal(requestURL)
end open location

on open torrentFiles
    repeat with torrentFile in torrentFiles
        my openInTerminal(POSIX path of (contents of torrentFile))
    end repeat
end open

on openInTerminal(requestText)
    set runnerSource to POSIX path of (path to resource "run.command")
    set tesseraPathSource to POSIX path of (path to resource "tessera-path")
    set requestDirectory to do shell script "/usr/bin/mktemp -d /tmp/tessera.XXXXXXXX"
    set runnerPath to requestDirectory & "/open.command"
    set tesseraPathFile to requestDirectory & "/tessera-path"
    set requestPath to requestDirectory & "/request"
    try
        my writeRequest(requestText, requestPath)
        do shell script "/usr/bin/install -m 700 " & quoted form of runnerSource & " " & quoted form of runnerPath
        do shell script "/bin/cp " & quoted form of tesseraPathSource & " " & quoted form of tesseraPathFile
        do shell script "/usr/bin/open -b com.apple.Terminal " & quoted form of runnerPath
    on error errorMessage number errorNumber
        do shell script "/bin/rm -rf " & quoted form of requestDirectory
        error errorMessage number errorNumber
    end try
end openInTerminal

on writeRequest(requestText, requestPath)
    set requestFile to open for access (POSIX file requestPath) with write permission
    try
        write requestText to requestFile as «class utf8»
    on error errorMessage number errorNumber
        close access requestFile
        error errorMessage number errorNumber
    end try
    close access requestFile
end writeRequest
