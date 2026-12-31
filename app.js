const $=id=>document.getElementById(id);
let S={msgs:[],facts:[],sums:[],done:0,del:[],cfg:{engine:'server',url:'https://api.groq.com/openai/v1',key:'',model:'',voice:'',rate:0.95,phones:false,init:true,save:true,theme:''}};
let db,temp=[],engine,busy=false,inCall=false,muted=false,rec,speaking=0,gen=0,abort,lock;
const idb=(mode,f)=>new Promise((ok,no)=>{const t=db.transaction('s',mode),r=f(t.objectStore('s'));t.oncomplete=()=>ok(r.result);t.onerror=()=>no(t.error)});
const save=()=>idb('readwrite',s=>s.put(S,'state'));
let timer,syncing;
const persist=()=>{clearTimeout(timer);timer=setTimeout(sync,4000);return save()};
const key=x=>x.t+'|'+(x.r||x.c);
function sync(){return syncing??=doSync().finally(()=>syncing=null)}
async function doSync(tries=2){
 const {repo,gh}=S.cfg;if(!repo||!gh)return;
 const api='https://api.github.com/repos/'+repo,H={Authorization:'Bearer '+gh,Accept:'application/vnd.github+json'};
 try{
  let r=await fetch(api+'/contents/geheugen.json',{headers:H,cache:'no-store'}),sha,far={};
  if(r.ok){const f=await r.json();sha=f.sha;const b=f.content?f:await(await fetch(api+'/git/blobs/'+sha,{headers:H})).json();
   far=JSON.parse(new TextDecoder().decode(Uint8Array.from(atob(b.content.replace(/\s/g,'')),c=>c.charCodeAt(0))))}
  else if(r.status!==404)throw Error(r.status);
  const gone=new Set([...S.del,...far.del||[]]);
  for(const k of ['msgs','facts','sums'])S[k]=[...new Map([...far[k]||[],...S[k]].map(x=>[key(x),x])).values()].filter(x=>!gone.has(key(x))).sort((a,b)=>a.t-b.t);
  S.del=[...gone];S.doneT=Math.max(S.doneT,far.doneT||0);await save();render();
  const data={msgs:S.msgs,facts:S.facts,sums:S.sums,del:S.del,doneT:S.doneT},json=JSON.stringify(data);
  if(json!==JSON.stringify(far)){
   let bin='';for(const b of new TextEncoder().encode(json))bin+=String.fromCharCode(b);
   r=await fetch(api+'/contents/geheugen.json',{method:'PUT',headers:H,body:JSON.stringify({message:'geheugen',content:btoa(bin),sha})});
   if((r.status===409||r.status===422)&&tries)return doSync(tries-1);
   if(!r.ok)throw Error(r.status);
  }
  $('sync').textContent='Gesynchroniseerd om '+new Date().toLocaleTimeString('nl-BE');
 }catch(e){$('sync').textContent='Synchroniseren mislukt ('+e.message+'). Controleer repository, sleutel en internet.'}
}
const day=(t=Date.now())=>new Date(t).toLocaleDateString('sv');
const all=()=>[...S.msgs,...temp].sort((a,b)=>a.t-b.t);

/* ---------- AI ---------- */
async function llm(messages,onText){
 const c=S.cfg;let out='';
 if(c.engine==='phone'){
  if(!engine){
   const a=await navigator.gpu?.requestAdapter();if(!a)throw Error('Dit toestel ondersteunt geen WebGPU. Kies "Server" bij Instellingen.');
   const W=await import('https://cdn.jsdelivr.net/npm/@mlc-ai/web-llm@0.2.79/+esm');
   const id=a.features.has('shader-f16')?'Llama-3.2-3B-Instruct-q4f16_1-MLC':'Llama-3.2-1B-Instruct-q4f32_1-MLC';
   engine=await W.CreateMLCEngine(id,{initProgressCallback:p=>$('state').textContent=$('info').textContent=p.text});
  }
  for await(const x of await engine.chat.completions.create({messages,stream:true,temperature:.8,max_tokens:350})){out+=x.choices[0]?.delta?.content||'';onText?.(out)}
  return out;
 }
 if(!c.model)throw Error('Kies eerst een model bij Instellingen.');
 abort=new AbortController();
 const r=await fetch(c.url+'/chat/completions',{method:'POST',signal:abort.signal,headers:{'Content-Type':'application/json',...(c.key&&{Authorization:'Bearer '+c.key})},body:JSON.stringify({model:c.model,messages,stream:true,temperature:.8})});
 if(!r.ok)throw Error(r.status===429?'De gratis limiet van de server is bereikt. Probeer later opnieuw.':'Serverfout '+r.status);
 const rd=r.body.getReader(),dec=new TextDecoder();let buf='';
 for(;;){const {done,value}=await rd.read();if(done)break;buf+=dec.decode(value,{stream:true});const L=buf.split('\n');buf=L.pop();
  for(const l of L){if(!l.startsWith('data:')||l.includes('[DONE]'))continue;out+=JSON.parse(l.slice(5)).choices?.[0]?.delta?.content||'';onText?.(clean(out))}}
 return clean(out);
}
const clean=s=>s.replace(/<think>[\s\S]*?(<\/think>|$)/g,'').trimStart();

function prompt(last,mode){
 const words=(last.toLowerCase().match(/\p{L}{5,}/gu)||[]);
 const old=all().slice(0,-16).filter(m=>words.some(w=>m.c.toLowerCase().includes(w))).slice(-5).map(m=>`${day(m.t)} ${m.r==='user'?'Ruben':'Julien'}: ${m.c.slice(0,160)}`);
 const sys=`Tu es Julien, un Parisien de 30 ans, ami de Ruben, un Belge néerlandophone débutant en français. Tu joues un personnage : si on te le demande sincèrement, tu dis que tu es une IA.
Ta vie de personnage : tu habites le 11e, tu es graphiste, fan de foot, tu rates souvent tes crêpes, tu as une petite sœur, Camille. Tu es drôle, spontané, tu taquines gentiment.
Français de France uniquement, oral et moderne (du coup, carrément, t'as vu), phrases courtes et simples (niveau A1-A2, monte si Ruben progresse). Pas de belgicismes.
Réponds en 1 à 3 phrases. Parle aussi de toi, relance, change de sujet si ça s'essouffle, ne répète pas tes questions.
Si Ruben demande une explication ou ne comprend pas, explique en néerlandais.
${mode==='call'?"C'est un appel : pas d'emojis, pas de listes, ne corrige pas les fautes sauf s'il le demande.":"C'est un chat. S'il fait une vraie faute, ajoute à la fin une seule ligne en néerlandais commençant par 💡."}
Aujourd'hui : ${new Date().toLocaleString('fr-FR')}.
SOUVENIRS (redemande comment se sont passés les événements dont la date est passée) :
${S.facts.slice(-50).map(f=>'- '+f.c).join('\n')}
RÉSUMÉS :
${S.sums.slice(-10).map(s=>day(s.t)+': '+s.c).join('\n')}
ANCIENS EXTRAITS :
${old.join('\n')}`;
 return [{role:'system',content:sys},...all().slice(-16).map(m=>({role:m.r,content:m.c}))];
}
function add(r,c,via){const m={r,c,via,t:Date.now()};(S.cfg.save?S.msgs:temp).push(m);if(S.cfg.save)persist();render();return m}

async function remember(){
 const part=S.msgs.filter(m=>m.t>S.doneT).slice(0,30);if(busy||!part.some(m=>m.r==='user'))return;
 busy=true;
 try{const out=await llm([{role:'system',content:`Note ce que Ruben a dit (nom, goûts, famille, travail, projets, niveau de français). Date du jour : ${day()}. Convertis "demain" etc. en dates. N'invente rien. Ne note rien sur la santé mentale ni la vie sexuelle. Format strict, une ligne par élément :
FAIT: ...
RESUME: une ou deux phrases sur la conversation`},{role:'user',content:part.map(m=>(m.r==='user'?'Ruben: ':'Julien: ')+m.c).join('\n').slice(-5000)}]);
  const t=part.at(-1).t;
  for(const [,k,v] of out.matchAll(/(FAIT|RESUME|RÉSUMÉ)\s*\**\s*:\s*(.+)/g)){const list=k==='FAIT'?S.facts:S.sums;if(!list.some(x=>x.c===v.trim()))list.push({c:v.trim(),t})}
  S.doneT=t;await persist();
 }catch(e){console.warn(e)}busy=false;render();
}

async function talk(text,mode){
 if(busy){$('state').textContent='Julien is nog bezig, even wachten.';return false}
 busy=true;const me=++gen;let spoken=0,full='';
 if(text)add('user',text,mode);
 const msgs=prompt(text||'',mode);
 if(!text)msgs.push({role:'user',content:"(Ruben ne dit rien. Commence toi-même : prends des nouvelles, reparle d'un souvenir ou raconte un truc de ta journée.)"});
 const bubble=mode==='chat'?$('log').appendChild(Object.assign(document.createElement('div'),{className:'m',textContent:'…'})):null;
 try{
  full=await llm(msgs,o=>{if(me!==gen)return;if(bubble)bubble.textContent=o;else{$('said').textContent=o;const m=o.slice(spoken).match(/^[\s\S]*[.!?…]\s/);if(m){say(m[0]);spoken+=m[0].length}}});
  if(mode==='call'&&me===gen&&inCall)say(full.slice(spoken));
 }catch(e){if(e.name!=='AbortError'){$('state').textContent=e.message;alert(e.message)}}
 busy=false;if(full)add('assistant',full,mode);else render();
 if(S.msgs.filter(m=>m.t>S.doneT).length>=12&&!inCall)remember();
 return true;
}

/* ---------- stem ---------- */
const voices=()=>speechSynthesis.getVoices().filter(v=>v.lang.replace('_','-')==='fr-FR');
function fillVoices(){$('voice').replaceChildren(...voices().map(v=>new Option(v.name,v.name)));$('voice').value=S.cfg.voice||$('voice').value}
function say(t){t=t.replace(/💡.*|\p{Extended_Pictographic}|\*/gu,'').trim();if(!t||!inCall)return;
 const u=new SpeechSynthesisUtterance(t);u.lang='fr-FR';u.rate=+S.cfg.rate;const v=voices().find(v=>v.name===S.cfg.voice)||voices()[0];if(v)u.voice=v;
 const g=gen;speaking++;$('face').className='talk';if(!S.cfg.phones)rec?.abort();
 u.onend=u.onerror=()=>{if(g!==gen)return;if(--speaking<=0){speaking=0;$('face').className='';listen()}};speechSynthesis.speak(u)}
function stopVoice(){gen++;abort?.abort();engine?.interruptGenerate?.();speaking=0;speechSynthesis.cancel();$('face').className=''}
const SR=window.SpeechRecognition||window.webkitSpeechRecognition;
function listen(){
 if(!inCall||muted||rec||(speaking&&!S.cfg.phones))return;
 rec=new SR();rec.lang='fr-FR';rec.interimResults=true;
 rec.onresult=async e=>{const r=e.results[e.results.length-1],t=r[0].transcript.trim();$('heard').textContent=t;$('face').className='hear';
  if(speaking&&t.length>5)stopVoice();
  if(r.isFinal&&t&&!speaking){$('state').textContent='Julien denkt na…';for(let i=0;i<20&&busy;i++)await new Promise(o=>setTimeout(o,250));await talk(t,'call');if(inCall)$('state').textContent='In gesprek';listen()}};
 rec.onerror=e=>{if(e.error==='not-allowed'){$('state').textContent='Geef Chrome toegang tot de microfoon.';muted=true}};
 rec.onend=()=>{rec=null;setTimeout(listen,300)};rec.start();
}
function callUI(){$('call').hidden=inCall;for(const i of ['end','mute','cut'])$(i).hidden=!inCall}
$('call').onclick=async()=>{if(!SR)return alert('Gebruik Google Chrome voor spraak.');inCall=true;muted=false;callUI();$('state').textContent='In gesprek';
 try{lock=await navigator.wakeLock?.request('screen')}catch{}
 speechSynthesis.speak(new SpeechSynthesisUtterance(''));await talk('','call');listen()};
$('end').onclick=()=>{inCall=false;stopVoice();rec?.abort();lock?.release();callUI();$('state').textContent='Gesprek beëindigd';setTimeout(remember,800)};
$('mute').onclick=()=>{muted=!muted;$('mute').textContent=muted?'🔇 Micro uit':'🎤 Micro aan';muted?rec?.abort():listen()};
$('cut').onclick=$('face').onclick=()=>{if(inCall){stopVoice();listen()}};

/* ---------- schermen ---------- */
const el=(tag,text,fn)=>{const e=document.createElement(tag);e.textContent=text;if(fn)e.onclick=fn;return e};
function render(){
 $('log').replaceChildren(...all().slice(-100).map(m=>{const d=el('div',m.c);d.className='m'+(m.r==='user'?' me':'');
  if(m.r!=='user')d.append(el('small','Uitleg in het Nederlands',async ev=>{const s=ev.target;s.textContent='Even…';try{s.textContent=await llm([{role:'user',content:'Vertaal naar het Nederlands en leg 1 à 2 moeilijke woorden en de uitspraak uit, kort: '+m.c}])}catch(e){s.textContent=e.message}}));return d}));
 const item=(list,x)=>{const p=el('p',x.c+' ');p.append(el('button','Vergeet',()=>{S.del.push(key(x));list.splice(list.indexOf(x),1);persist();render()}));return p};
 const days={};for(const m of S.msgs)(days[day(m.t)]??=[]).push(m);
 $('mem').replaceChildren(el('h3','Wat Julien onthoudt'),...S.facts.map(f=>item(S.facts,f)),
  el('button','Zelf iets toevoegen',()=>{const c=window.prompt('Wat moet Julien onthouden?');if(c){S.facts.push({c,t:Date.now()});persist();render()}}),
  el('h3','Samenvattingen'),...S.sums.map(s=>item(S.sums,s)),el('h3','Eerdere gesprekken'),
  ...Object.entries(days).reverse().map(([d,ms])=>{const x=el('details','');x.append(el('summary',`${d}: ${ms.length} berichten`),...ms.map(m=>el('p',(m.via==='call'?'📞 ':'💬 ')+(m.r==='user'?'Jij: ':'Julien: ')+m.c)),
   el('button','Wis deze dag',()=>{if(!confirm('Gesprekken en herinneringen van '+d+' wissen?'))return;const keep=a=>a.filter(y=>day(y.t)!==d);S.del.push(...[...S.msgs,...S.facts,...S.sums].filter(y=>day(y.t)===d).map(key));S.msgs=keep(S.msgs);S.facts=keep(S.facts);S.sums=keep(S.sums);persist();render()}));return x}),
  el('button','Alles wissen',()=>{if(confirm('Echt alles wissen?')){S.del.push(...[...S.msgs,...S.facts,...S.sums].map(key));S.msgs=[];S.facts=[];S.sums=[];temp=[];persist();render()}}));
 $('chat').classList.contains('on')&&($('log').lastChild?.scrollIntoView());
}
async function greet(){const l=all().at(-1);if(S.cfg.init&&(S.cfg.engine==='phone'||S.cfg.model)&&!inCall&&!busy&&(!l||Date.now()-l.t>4*36e5)){await sync();await remember();talk('','chat')}}
document.querySelectorAll('nav button').forEach(b=>b.onclick=()=>{document.querySelectorAll('nav button,section').forEach(e=>e.classList.remove('on'));b.classList.add('on');$(b.dataset.p).classList.add('on');render();if(b.dataset.p==='chat')greet()});
$('send').onclick=async()=>{const t=$('txt').value.trim();if(!t||busy)return;$('txt').value='';await talk(t,'chat')};
$('txt').onkeydown=e=>{if(e.key==='Enter')$('send').click()};
$('mic').onclick=()=>{if(!SR||inCall)return;const r=new SR();r.lang='fr-FR';$('mic').textContent='🔴';r.onresult=e=>$('txt').value=e.results[0][0].transcript;r.onend=()=>$('mic').textContent='🎤';r.start()};
const theme=()=>document.documentElement.dataset.t=S.cfg.theme||(matchMedia('(prefers-color-scheme:dark)').matches?'dark':'light');
$('theme').onclick=()=>{S.cfg.theme=document.documentElement.dataset.t==='dark'?'light':'dark';theme();persist()};
$('models').onclick=async()=>{try{const r=await fetch(S.cfg.url+'/models',{headers:S.cfg.key?{Authorization:'Bearer '+S.cfg.key}:{}});if(!r.ok)throw Error('fout '+r.status);
 const ids=(await r.json()).data.map(m=>m.id).filter(i=>!/whisper|guard|tts|orpheus|embed|compound/i.test(i)).sort();$('model').replaceChildren(...ids.map(i=>new Option(i,i)));S.cfg.model=ids.find(i=>i===S.cfg.model)||ids[0]||'';$('model').value=S.cfg.model;persist();$('info').textContent=ids.length+' modellen gevonden'}catch(e){$('info').textContent='Lukt niet: '+e.message}};
$('now').onclick=()=>sync();
$('exp').onclick=()=>{const a=el('a','');a.href=URL.createObjectURL(new Blob([JSON.stringify({...S,cfg:{...S.cfg,key:'',gh:''}})]));a.download=`julien-${day()}.json`;a.click()};
$('imp').onchange=async e=>{try{const d=JSON.parse(await e.target.files[0].text());if(!Array.isArray(d.msgs))throw 0;S={...d,del:d.del||[],cfg:{...d.cfg,key:S.cfg.key,gh:S.cfg.gh,repo:S.cfg.repo}};await persist();location.reload()}catch{alert('Geen geldige back-up.')}};

const open=indexedDB.open('julien',1);open.onupgradeneeded=()=>open.result.createObjectStore('s');
open.onsuccess=async()=>{db=open.result;const s=await idb('readonly',s=>s.get('state'));if(s)S={...S,...s,cfg:{...S.cfg,...s.cfg}};
 S.doneT??=S.msgs[S.done-1]?.t||0;
 for(const k of ['engine','url','key','rate','phones','init','save','model','repo','gh']){const e=$(k),p=e.type==='checkbox'?'checked':'value';if(k==='model'&&S.cfg.model)e.add(new Option(S.cfg.model));e[p]=S.cfg[k]??'';e.onchange=()=>{S.cfg[k]=k==='url'?e.value.replace(/\/+$/,''):e[p];persist()}}
 $('voice').onchange=()=>{S.cfg.voice=$('voice').value;persist()};speechSynthesis.onvoiceschanged=fillVoices;fillVoices();theme();render();navigator.storage?.persist?.();sync();};
document.addEventListener('visibilitychange',()=>{if(inCall)return;if(document.hidden)remember().then(sync);else sync()});
navigator.serviceWorker?.register('sw.js');
