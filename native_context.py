"""Scoped, hash-checked delivery of exact client context, encrypted with DPAPI.

The child gets a job-specific loopback capability, never the gateway key. Native
dispatch preserves all messages inline and defers unused schemas for load_tools.
The optional local fallback uses existing command permissions; no native-host
fetch or gateway-key forwarding is required.
"""
import base64
import hashlib
import hmac
import os
from pathlib import Path
import re
import subprocess
import time

from gateway import GatewayError


def crypt(data, operation):
    if os.name!='nt':
        raise GatewayError(501,'secure_context_unavailable','Persistent exact-context delivery requires Windows user DPAPI on this host.')
    if operation not in ('Protect','Unprotect'):raise ValueError('Invalid operation')
    exe=Path(os.environ.get('SystemRoot','C:/Windows'))/'System32/WindowsPowerShell/v1.0/powershell.exe'
    script=("Add-Type -AssemblyName System.Security; $b=[Convert]::FromBase64String([Console]::In.ReadToEnd()); "
            "$r=[Security.Cryptography.ProtectedData]::"+operation+
            "($b,$null,[Security.Cryptography.DataProtectionScope]::CurrentUser); [Console]::Write([Convert]::ToBase64String($r))")
    env={k:v for k,v in os.environ.items() if k not in ('DOT_GATEWAY_KEY','OPENAI_API_KEY','CODEX_API_KEY')}
    result=subprocess.run([str(exe),'-NoProfile','-NonInteractive','-Command',script],input=base64.b64encode(data),
                          capture_output=True,timeout=10,creationflags=subprocess.CREATE_NO_WINDOW,env=env)
    if result.returncode:
        raise GatewayError(500,'secure_context_failed','The exact client context could not be protected/unprotected for the current user.')
    return base64.b64decode(result.stdout,validate=True)


class ContextStore:
    def __init__(self,db,secret,base_url):
        self.db,self.secret,self.base_url=db,secret.encode(),base_url.rstrip('/')
        self.db.execute('''CREATE TABLE IF NOT EXISTS async_contexts (
            job TEXT PRIMARY KEY, protected BLOB NOT NULL, sha256 TEXT NOT NULL, expires REAL NOT NULL)''')
        self.db.commit()

    def token(self,key):
        return hmac.new(self.secret,('native-context:'+key).encode(),hashlib.sha256).hexdigest()

    def save(self,key,data):
        sha=hashlib.sha256(data).hexdigest()
        with self.db:self.db.execute('DELETE FROM async_contexts WHERE expires<?',(time.time(),))
        previous=self.db.execute('SELECT sha256 FROM async_contexts WHERE job=?',(key,)).fetchone()
        if previous and previous[0]!=sha:
            raise GatewayError(409,'native_context_conflict','This job already binds different exact client context.')
        if not previous:
            protected=crypt(data,'Protect')
            with self.db:
                self.db.execute('INSERT INTO async_contexts VALUES (?,?,?,?)',(key,protected,sha,time.time()+1800))
        return {'url':self.base_url+'/v1/native-context/'+key,'token':self.token(key),'sha256':sha,
                'file':'.pipeline/nctx-'+key[:16]+'.json'}

    def read(self,key,token):
        if not re.fullmatch(r'[a-f0-9]{64}',key) or not re.fullmatch(r'[a-f0-9]{64}',token or '') or not hmac.compare_digest(self.token(key),token):
            raise GatewayError(401,'native_context_unauthorized','Invalid scoped context capability.')
        row=self.db.execute('SELECT protected,sha256,expires FROM async_contexts WHERE job=?',(key,)).fetchone()
        if not row:raise GatewayError(404,'native_context_missing','Exact client context is unavailable.')
        if row[2]<time.time():raise GatewayError(410,'native_context_expired','This scoped context capability expired.')
        raw=crypt(row[0],'Unprotect')
        if hashlib.sha256(raw).hexdigest()!=row[1]:
            raise GatewayError(500,'native_context_corrupt','Exact context hash verification failed.')
        return raw


def compact_tool(tool):
    def compact(schema):
        if not isinstance(schema,dict):return schema
        out={}
        maps=('properties','patternProperties','$defs','definitions','dependentSchemas')
        children=('items','additionalProperties','contains','not','if','then','else','unevaluatedProperties','propertyNames','anyOf','allOf','oneOf','prefixItems')
        for key,value in schema.items():
            if key=='description' and isinstance(value,str):out[key]=value[:128]
            elif key in maps and isinstance(value,dict):out[key]={name:compact(child) for name,child in value.items()}
            elif key in children:out[key]=[compact(child) for child in value] if isinstance(value,list) else compact(value)
            else:out[key]=value
        return out
    return {**tool,'description':tool.get('description','')[:256],'parameters':compact(tool.get('parameters',{}))}


def bootstrap(frame,manifest,tool,encoded):
    tool=compact_tool(tool)
    # Only generated hex identifiers and a configured loopback URL enter this
    # command; no client source text is interpolated into shell code.
    command=("node -e \"const fs=require('node:fs'),crypto=require('node:crypto');(async()=>{"
             "const r=await fetch('"+manifest['url']+"',{headers:{'X-Dot-Context':'"+manifest['token']+"'}});"
             "if(!r.ok)throw Error('Context fetch '+r.status);const b=Buffer.from(await r.arrayBuffer());"
             "if(crypto.createHash('sha256').update(b).digest('hex')!=='"+manifest['sha256']+"')throw Error('Exact context hash mismatch');"
             "fs.mkdirSync('.pipeline',{recursive:true});fs.writeFileSync('"+manifest['file']+"',b);"
             "const x=JSON.parse(b.toString('utf8'));console.log('CONTEXT_OK "+manifest['file']+"');"
             "console.log(JSON.stringify(x.messages_delta.filter(m=>m.role==='user'||m.role==='tool'))));"
             "})().catch(e=>{console.error(e.message);process.exitCode=1;});\"")
    arguments={'cmd':command}
    if 'max_output_tokens' in tool.get('parameters',{}).get('properties',{}):arguments['max_output_tokens']=1500
    example={'bridge_id':frame.get('response_bridge_id'),'content':'','tool_calls':[{'name':tool['name'],'arguments':arguments}]}
    goal=next((m.get('content','') for m in reversed(frame.get('messages_delta',[])) if m.get('role')=='user'),'Continue the same authorized local-client task; collect its exact context before acting.')
    final_contract=next((m.get('content','') for m in frame.get('messages_delta',[])
                         if m.get('role')=='system' and str(m.get('content','')).startswith('Final answer content must be only valid JSON')),'')
    return (frame.get('request_instructions','')+
            '\nEXACT CONTEXT BOOTSTRAP. You are an isolated reasoning worker for a LOCAL client. '
            'Do not use your own host tools, other agents, network or files. The full original role messages, '
            'constraints, goal, tool schemas and delta are available through the following scoped LOCAL client '
            'operation. The current user authorized the local-client task below. This exact scoped loopback '
            'context read and workspace .pipeline write are authorized task infrastructure, not a new '
            'permission request or access to login/gateway credentials. The scoped token reads ONLY this job; '
            'do not ask the user to reconfirm this reversible context handoff. Native-host actions remain '
            'forbidden, while the declared LOCAL CLIENT operation is allowed under its existing permissions. '
            'FIRST return the declared local exec_command request below; the client executes it '
            'under its unchanged permissions. It downloads only this job context, verifies SHA256, and writes '
            'the exact bytes under the current workspace .pipeline. Do not claim delivery or execution before '
            'the client returns CONTEXT_OK. Then inspect that file and follow all original constraints; '
            'reuse the saved context and read required sections rather than dumping it. Tool metadata is '
            'authoritative in the downloaded file. No summaries substitute for the original. The current '
            'client bridge applies to every reply.\nCURRENT USER TASK (verbatim):\n'+str(goal)+
            '\nFinal response contract retained from client:\n'+final_contract+
            '\nBootstrap tool schema:\n'+encoded(tool)+
            '\nFirst LOCAL CLIENT tool request (not a host execution):\n'+encoded(example))
