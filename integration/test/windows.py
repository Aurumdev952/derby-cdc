"""windows.py <java 25 home here> <work dir> <VM control url> : the checks of e2e.py with the POS in a Windows machine that this computer runs.
The control url takes PowerShell on /run and files on /put/<name>, and serves files placed in <work dir>/www. 10.0.2.2 is this computer as QEMU's user network shows it."""
import sys; CTL = sys.argv.pop(3); import e2e, json, os, shutil, time, urllib.request
from e2e import *
WWW = os.environ['WWW']
def ps(c, t=590): return urllib.request.urlopen(urllib.request.Request(CTL+'/run', c.encode()), timeout=t).read().decode('utf-8', 'replace').strip()
class WinPos(Pos):
    root = 'C:\\pos dir\\'
    def __init__(s, site, t):
        super().__init__(site, 1527, t); shutil.make_archive(f'{WWW}/{site}', 'zip', s.dir); shutil.copy(JAR, WWW+'/pos.jar'); shutil.copy(W+'/certs/ca.pem', WWW+'/ca.pem'); s.d = s.root+site
        ps(f"Stop-Process -Force -Name java,agent-* -ErrorAction SilentlyContinue; Start-Sleep 1; Remove-Item -Recurse -Force '{s.d}' -ErrorAction SilentlyContinue; New-Item -Force -ItemType Directory '{s.d}' | Out-Null; cd C:\\; foreach($f in '{site}.zip','pos.jar','ca.pem'){{ [Net.WebClient]::new().DownloadFile(\"http://10.0.2.2:28099/$f\", \"C:\\$f\") }}; Expand-Archive -Force C:\\{site}.zip '{s.d}'")
    def start(s, sync=True):
        env = f"$i.EnvironmentVariables['WAREHOUSE_URL']='https://10.0.2.2:{s.link.port}'; $i.EnvironmentVariables['WAREHOUSE_TOKEN']='{s.token}';" if sync else "$i.EnvironmentVariables.Remove('WAREHOUSE_URL');"
        s.ready = ps(f"$i=New-Object Diagnostics.ProcessStartInfo; $i.FileName=(Get-ChildItem C:\\jdk -Recurse -Filter java.exe)[0].FullName; $i.WorkingDirectory='{s.d}'; $i.UseShellExecute=$false; $i.RedirectStandardInput=$true; $i.RedirectStandardOutput=$true; {env} $i.Arguments='{' '.join(SMALL)} -Dwarehouse.ca_file=C:\\ca.pem {' '.join(s.args)} -jar C:\\pos.jar \"{s.d}\\posdb\" 1527 {s.release}'; $global:p=[Diagnostics.Process]::Start($i); while(($l=$global:p.StandardOutput.ReadLine()) -ne $null){{ if($l.StartsWith('READY')){{ $l; break }} }}")
        assert s.ready.startswith('READY'), s.ready or ps(f"gc '{s.d}\\derby.log' -Tail 40")
    def do(s, c):
        r = ps("$global:p.StandardInput.WriteLine('" + c.replace("'", "''") + "'); $global:p.StandardOutput.ReadLine()"); assert r.startswith('OK'), r; return r[3:]
    def quit(s): ps("$global:p.StandardInput.WriteLine('quit'); $global:p.WaitForExit(30000)")
    def agents(s): return [int(x) for x in ps("(Get-Process agent-* -ErrorAction SilentlyContinue).Id").split()]
    def kill(s): ps("Stop-Process -Force -Id $global:p.Id; $global:p.WaitForExit()")
    def kill_agent(s): ps("Stop-Process -Force -Name agent-*")
    def log(s): return ps(f"gc '{s.d}\\posdb.warehouse-sync\\agent.log' -ErrorAction SilentlyContinue | Out-String")
    def dump(s): s.do('dump C:\\dump.tsv'); ps("irm http://10.0.2.2:28099/put/dump.tsv -Method Post -InFile C:\\dump.tsv | Out-Null"); return open(WWW+'/dump.tsv', encoding='utf-8').read()
central_up(); approve(LIST); t = template('template')
print('      '+ps("(Get-CimInstance Win32_OperatingSystem).Caption + ', virus scanner on: ' + (Get-MpComputerStatus).RealTimeProtectionEnabled")); print('      '+ps("if(!(Test-Path C:\\jdk)){ [Net.WebClient]::new().DownloadFile('http://10.0.2.2:28099/jdk.zip','C:\\jdk.zip'); Add-Type -A System.IO.Compression.FileSystem; [IO.Compression.ZipFile]::ExtractToDirectory('C:\\jdk.zip','C:\\jdk') }; 'java ready'"))
if 'SPEED' in os.environ: # the same till with and without the agent, taking turns
    a = WinPos('speed', t); took = {True: [], False: []}
    for sync in [False, True, True, False, False, True, True, False]: a.start(sync); time.sleep(2); a.do('sell 1500'); took[sync].append(a.do('sell 1500')); assert bool(a.agents()) == sync; a.quit()
    print('      microseconds per sale, median and 99th percentile, four runs each'); print('      without:', took[False]); print('      with:   ', took[True]); compose('down', '-v'); sys.exit()
a = WinPos(os.environ.get('SITE', 'win-01'), t); first(a)
files = lambda d: ps(f"(Get-ChildItem '{a.d}\\{d}' -Filter log*.dat).Count"); check('win-01: Derby can still clean up its log files', int(files('posdb\\log')) < 40, files('posdb\\log')+' in Derby, '+files('posdb.warehouse-sync\\wal')+' held by the agent')
a.quit(); ps(f"Copy-Item -Recurse '{a.d}\\posdb' '{a.d}\\backup'"); a.start(); a.do('sql delete from SALE_ITEM where LINE_NO=2'); time.sleep(2); a.quit(); check('win-01: agent stops when the POS closes', wait(lambda: not a.agents(), 10))
ps(f"Remove-Item -Recurse -Force '{a.d}\\posdb'; Copy-Item -Recurse '{a.d}\\backup' '{a.d}\\posdb'"); a.start(); a.do('sql update SALE set TOTAL=2 where ID=11')
want = len([l for l in a.dump().splitlines() if l.startswith('APP.SALE_ITEM\t')]); check('win-01: database restored from a backup', wait(lambda: sql("select count(*) from current_row where tbl='APP.SALE_ITEM'") == str(want), 60), f'{want} sale lines')
free = int(ps("[int]((Get-PSDrive C).Free/1MB)")); a.quit(); a.args = [f'-Dwarehouse.min_free_mb={free-1500}']; a.start(); a.link.cut(); a.do('sql update SALE_ITEM set QUANTITY=QUANTITY+1'); time.sleep(1); ps(f"fsutil file createnew C:\\big {2500 << 20}")
left = lambda: int(ps(f"(Get-ChildItem '{a.d}\\posdb.warehouse-sync\\journal','{a.d}\\posdb.warehouse-sync\\wal').Count")); check('win-01: with little disk space left, the agent gives its queue back and pauses', wait(lambda: 'paused: the disk has' in a.log() and left() == 0, 30)); a.do('sql update SALE set TOTAL=TOTAL+1')
a.link.up = True; ps('Remove-Item C:\\big'); a.same('catches up when there is space again', 60)
print('      agent memory and processor time: '+ps("Get-Process agent-* | % { '{0:n0} MB, {1:n1} s' -f ($_.PeakWorkingSet64/1MB), $_.CPU }")); a.quit(); print('      agent log:\n'+a.log()[-1500:]); print(f'{sum(results)} of {len(results)} passed'); compose('down', '-v')
