import re,sys,os,glob
root=sys.argv[1] if len(sys.argv)>1 else os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
def rd(p): return open(os.path.join(root,p)).read()
cfgsrc=rd('src/config.js'); lines=cfgsrc.split('\n')
doc=rd('docs/reference/config.md')
for f in glob.glob(root+'/docs/reference/*.md'):
    if not f.endswith(('/cli.md','/config.md')): pass
alldocs=doc
# config keys
keys=set()
def span(start_pat,end_pat):
    s=next(i for i,l in enumerate(lines) if re.search(start_pat,l)); e=next(i for i in range(s+1,len(lines)) if re.search(end_pat,lines[i])); return lines[s:e]
dg=span(r'^export const DEFAULT_GLOBAL_CONFIG',r'^};')
for l in dg:
    m=re.match(r'^  (\w+):',l)
    if m: keys.add(m.group(1))
    m=re.match(r'^    (\w+):',l)
    if m: keys.add(m.group(1))   # lanePull/classes nested defaults
vg=span(r'^function validateGlobalConfig',r'^}\s*$')+span(r'^function validateLanePull',r'^}\s*$')+span(r'^function validatePriorityConfig',r'^}\s*$')+span(r'^function validateRunners',r'^}\s*$')
for l in vg:
    for m in re.finditer(r'\b(?:cfg|lp|lanePull|runner|r|rustfs|priority|p|c)\.(\w+)',l): keys.add(m.group(1))
vr=span(r'^function validateRepoConfig',r'^}\s*$')
for l in vr:
    for m in re.finditer(r'\b(?:cfg|lane)\.(\w+)',l): keys.add(m.group(1))
for pat in (r'^const (?:LANE_PULL_NUMBERS|LANE_PULL_PATHS|RUSTFS_STRINGS|CLASSES_\w*KEYS|CLASSES_KEYS) = \[(.*)\]',):
    for l in lines:
        m=re.match(pat,l)
        if m: keys|=set(re.findall(r"'(\w+)'",m.group(1)))
ag=rd('src/agent/config.js')
m=re.search(r"const KNOWN = new Set\(\[(.*?)\.\.\.Object",ag); keys|=set(re.findall(r"'(\w+)'",m.group(1)))
keys|=set(re.findall(r"(\w+): \d",re.search(r"const DEFAULTS = \{(.*?)\};",ag).group(1)))
keys|=set(re.findall(r"'(\w+)'",re.search(r"RUSTFS_KEYS = new Set\(\[(.*?)\]",ag).group(1)))
envs=set()
import glob as g
for d in ('src','bin'):
    for dp,_,fs in os.walk(os.path.join(root,d)):
        for f in fs:
            if f.endswith('.js'): envs|=set(re.findall(r"process\.env\.(LANE_[A-Z_]+|BOSUN_[A-Z_]+)",open(os.path.join(dp,f)).read()))
envs=sorted(e for e in envs if 'TEST' not in e)
print('env vars missing:',[e for e in envs if e not in doc])
keys-={'version','length','includes','some','map','filter','push','entries','keys','values','find','every','trim','test','join','slice','has','get','set','startsWith','endsWith','replace','match','toString','forEach','indexOf','reduce','split','flat','concat','add','delete','sort','toLowerCase','at','message','code','name','path','host','hostname','env','argv','stdout','stderr','exit','cwd','platform'}
missing=sorted(k for k in keys if not re.search(r'\b'+re.escape(k)+r'\b',doc))
print('config keys checked:',len(keys)); print('config missing:',missing)
# subcommands: usage() lines in bin/lane.js, plus switch cases, plus lane-store commands
lane=rd('bin/lane.js'); cli=rd('docs/reference/cli.md')
subs=set()
for m in re.finditer(r"^    case '([a-z-]+)'",lane,re.M): subs.add(m.group(1))
usage=lane[lane.index('function usage'):lane.index('function parseRunArgs')]
for m in re.finditer(r'^  lane ((?:[a-z-]+ ?)+)',usage,re.M): subs.add(m.group(1).strip())
for m in re.finditer(r"if \(sub === '([a-z]+)'\)|rest\[0\] === '([a-z]+)'",lane):
    pass
runner={'status','watch','offline','online','prewarm'}; subs|={'runner '+x for x in runner}; subs|={'pull check','pull gc','report cost','report losses','report phases','report placement','config effective'}
store=rd('src/store/cli.js'); subs|={'lane-store '+c for c in re.findall(r"command === '([a-z-]+)'",store)}
miss=[]
for s in sorted(subs):
    pat=s if s.startswith('lane-store') else 'lane '+s
    if s.startswith('lane-store'): ok=('`'+s.split()[1]+'`' in cli)
    elif s.startswith('remote-'): ok=('`'+s+'`' in cli or 'lane '+s in cli or s+'`' in cli or ', `'+s in cli)
    elif s=='runner status': ok='lane runner [status]' in cli
    else: ok=pat in cli
    if not ok and s not in ('version',) : miss.append(s)
    elif s=='version' and 'lane version' not in cli: miss.append(s)
print('subcommands checked:',len(subs)); print('cli missing:',miss)
# long flags in parser
flags=set(re.findall(r"case '(--[a-z-]+)'",lane))|set(re.findall(r"'(--[a-z-]+)'",rd('src/gc.js')))
flags|=set(re.findall(r"'(--[a-z][a-z-]+)'",store))|set(re.findall(r"^\s+'?([a-z][a-z-]+)'?: \{ type",store,re.M) and [])
flags|={'--'+k for k in re.findall(r"'?([a-z][a-z-]+)'?: \{ type",store)}
fm=sorted(f for f in flags if f not in cli)
print('flags checked:',len(flags)); print('flags missing:',fm)
# exit codes
codes=set(re.findall(r'`(\d{1,3})`',rd('docs/reference/exit-codes.md')))
srccodes=set()
import subprocess
for pat in (r'exitCode: *(\d+)',r'process\.exit\((\d+)\)',r'_EXIT_CODE = (\d+)',r'EXIT_CODE = (\d+)'):
    for d in ('src','bin','ops'):
        for dp,_,fs in os.walk(os.path.join(root,d)):
            for f in fs:
                if f.endswith('.js'):
                    for m in re.finditer(pat,open(os.path.join(dp,f)).read()): srccodes.add(m.group(1))
ec=[c for c in sorted(srccodes,key=int) if c not in codes and c not in ('0','55')]
print('exit codes in source but not in exit-codes.md:',ec)
if ec: bad_ec=True
bad=bool(missing or miss or fm or globals().get('bad_ec'))
sys.exit(1 if bad else 0)
