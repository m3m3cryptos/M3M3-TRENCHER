"use strict";

const $ = (selector) => document.querySelector(selector);
const $$ = (selector) => [...document.querySelectorAll(selector)];
const esc = (value) => String(value ?? "").replace(/[&<>'"]/g, (character) => ({
  "&":"&amp;", "<":"&lt;", ">":"&gt;", "'":"&#39;", '"':"&quot;",
})[character]);
const fmt = (value, digits=0) => value === null || value === undefined || value === "" ? "N/A" :
  typeof value === "number" ? value.toLocaleString(undefined,{maximumFractionDigits:digits}) : String(value);
// A count that is null/absent is UNAVAILABLE (source missing or not opened); 0 is a real counted zero.
const fmtCount = (value) => value === null || value === undefined || value === "" || !Number.isFinite(Number(value)) ? "UNAVAILABLE" : fmt(Number(value));
const numberValue = (value) => value===null||value===undefined||value===""||!Number.isFinite(Number(value)) ? null : Number(value);
const money = (value) => value === null || value === undefined ? "N/A" :
  `$${Number(value).toLocaleString(undefined,{maximumFractionDigits:0})}`;
const compactMoney = (value) => numberValue(value) === null ? "N/A" :
  new Intl.NumberFormat("en-US",{style:"currency",currency:"USD",notation:"compact",maximumFractionDigits:1}).format(Number(value));
const pct = (value) => value === null || value === undefined ? "N/A" :
  `${(Number(value)*100).toFixed(1)}%`;
const tone = (value) => {
  const state=String(value||"").toUpperCase();
  if(/FAIL|BLOCK|MISSING|DIVERGED|ERROR|UNAVAILABLE/.test(state)) return "bad";
  if(/UNKNOWN|HISTORICAL|CLOSED|DEGRADED|PARTIAL|WATCH|DEFER|NOT_READY|STOPPED|DISABLED/.test(state)) return "warn";
  if(/LIVE|VALID|MATCH|VERIFIED|HEALTHY|AVAILABLE|COMPLETE|RECOVERED|RUNNING|ONLINE|VALUE/.test(state)) return "good";
  return "neutral";
};
const pendingReads=new Map();
const api = (path) => {
  if(!pendingReads.has(path)){
    const request=fetch(path,{headers:{Accept:"application/json"}}).then((response)=>{
      if(!response.ok) throw new Error(`${path}: ${response.status}`);
      return response.json();
    }).finally(()=>pendingReads.delete(path));
    pendingReads.set(path,request);
  }
  return pendingReads.get(path);
};
const readableTime = (value) => value ? new Date(value).toLocaleString() : "timestamp unavailable";
const shortTime = (value) => value ? new Date(value).toLocaleTimeString([],{hour:"2-digit",minute:"2-digit",second:"2-digit"}) : "N/A";
const ageText = (seconds) => {
  if(!Number.isFinite(seconds)||seconds<0) return "N/A";
  if(seconds<60) return `${Math.round(seconds)}s`;
  if(seconds<3600) return `${Math.round(seconds/60)}m`;
  if(seconds<86400) return `${Math.round(seconds/3600)}h`;
  return `${Math.round(seconds/86400)}d`;
};
const poolAge = (token) => ageText(token.market?.pool_age_seconds ?? (token.pool_created_at&&token.timestamp
  ? (new Date(token.timestamp)-new Date(token.pool_created_at))/1000 : NaN));
const key = (label,value) => `<div class="key"><span>${esc(label)}</span><strong>${esc(fmt(value))}</strong></div>`;
const chip = (value, extra="") => `<span class="mini-chip ${tone(value)} ${esc(extra)}">${esc(fmt(value))}</span>`;
const LOGO_HOSTS = new Set(["gmgn.ai","assets.geckoterminal.com","coin-images.coingecko.com"]);
const LIVE_REFRESH_MS = 10000;
const RUN_INDEX_REFRESH_MS = 30000;
const MAX_ACTIVITY_DOM = 200;
const PIPELINE = [
  ["market","MARKET"],["liquidity","LIQUIDITY"],["activity","ACTIVITY"],["holder","HOLDERS"],["wallet","WALLET"],
  ["developer","DEV"],["lineage","LINEAGE"],["migration","MIGRATION"],["security","SECURITY"],
  ["fusion","FUSION"],["decision","DECISION"],["risk","RISK"],
];
/*
 * Lucide icon paths, matching apps/mobile/src/ui/nucleus/icons.ts.
 *
 * ISC License
 *
 * Copyright (c) 2026 Lucide Icons and Contributors
 *
 * Permission to use, copy, modify, and/or distribute this software for any
 * purpose with or without fee is hereby granted, provided that the above
 * copyright notice and this permission notice appear in all copies.
 *
 * THE SOFTWARE IS PROVIDED "AS IS" AND THE AUTHOR DISCLAIMS ALL WARRANTIES
 * WITH REGARD TO THIS SOFTWARE INCLUDING ALL IMPLIED WARRANTIES OF
 * MERCHANTABILITY AND FITNESS. IN NO EVENT SHALL THE AUTHOR BE LIABLE FOR
 * ANY SPECIAL, DIRECT, INDIRECT, OR CONSEQUENTIAL DAMAGES OR ANY DAMAGES
 * WHATSOEVER RESULTING FROM LOSS OF USE, DATA OR PROFITS, WHETHER IN AN
 * ACTION OF CONTRACT, NEGLIGENCE OR OTHER TORTIOUS ACTION, ARISING OUT OF
 * OR IN CONNECTION WITH THE USE OR PERFORMANCE OF THIS SOFTWARE.
 *
 * ---
 *
 * The MIT License (MIT) for Feather-derived Lucide icons
 *
 * Copyright (c) 2013-present Cole Bemis
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy
 * of this software and associated documentation files (the "Software"), to deal
 * in the Software without restriction, including without limitation the rights
 * to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
 * copies of the Software, and to permit persons to whom the Software is
 * furnished to do so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in all
 * copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 * FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
 * AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 * LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
 * OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
 * SOFTWARE.
 */
const NUCLEUS_ICONS = {
  market: `<path d="M12 16v5"/><path d="M16 14.639V21"/><path d="M20 10.656V21"/><path d="m22 3-8.646 8.646a.5.5 0 0 1-.708 0L9.354 8.354a.5.5 0 0 0-.707 0L2 15"/><path d="M4 18.463V21"/><path d="M8 14.656V21"/>`,
  liquidity: `<path d="M12 22a7 7 0 0 0 7-7c0-2-1-3.9-3-5.5s-3.5-4-4-6.5c-.5 2.5-2 4.9-4 6.5C6 11.1 5 13 5 15a7 7 0 0 0 7 7z"/>`,
  activity: `<path d="M22 12h-2.48a2 2 0 0 0-1.93 1.46l-2.35 8.36a.25.25 0 0 1-.48 0L9.24 2.18a.25.25 0 0 0-.48 0l-2.35 8.36A2 2 0 0 1 4.49 12H2"/>`,
  holder: `<path d="M16 21v-2a4 4 0 0 0-4-4H6a4 4 0 0 0-4 4v2"/><path d="M16 3.128a4 4 0 0 1 0 7.744"/><path d="M22 21v-2a4 4 0 0 0-3-3.87"/><circle cx="9" cy="7" r="4"/>`,
  wallet: `<path d="M19 7V4a1 1 0 0 0-1-1H5a2 2 0 0 0 0 4h15a1 1 0 0 1 1 1v4h-3a2 2 0 0 0 0 4h3a1 1 0 0 0 1-1v-2a1 1 0 0 0-1-1"/><path d="M3 5v14a2 2 0 0 0 2 2h15a1 1 0 0 0 1-1v-4"/>`,
  developer: `<path d="m18 16 4-4-4-4"/><path d="m6 8-4 4 4 4"/><path d="m14.5 4-5 16"/>`,
  lineage: `<path d="M15 6a9 9 0 0 0-9 9V3"/><circle cx="18" cy="6" r="3"/><circle cx="6" cy="18" r="3"/>`,
  migration: `<path d="m18 14 4 4-4 4"/><path d="m18 2 4 4-4 4"/><path d="M2 18h1.973a4 4 0 0 0 3.3-1.7l5.454-8.6a4 4 0 0 1 3.3-1.7H22"/><path d="M2 6h1.972a4 4 0 0 1 3.6 2.2"/><path d="M22 18h-6.041a4 4 0 0 1-3.3-1.8l-.359-.45"/>`,
  security: `<path d="M20 13c0 5-3.5 7.5-7.66 8.95a1 1 0 0 1-.67-.01C7.5 20.5 4 18 4 13V6a1 1 0 0 1 1-1c2 0 4.5-1.2 6.24-2.72a1.17 1.17 0 0 1 1.52 0C14.51 3.81 17 5 19 5a1 1 0 0 1 1 1z"/>`,
  fusion: `<path d="M12.83 2.18a2 2 0 0 0-1.66 0L2.6 6.08a1 1 0 0 0 0 1.83l8.58 3.91a2 2 0 0 0 1.66 0l8.58-3.9a1 1 0 0 0 0-1.83z"/><path d="M2 12a1 1 0 0 0 .58.91l8.6 3.91a2 2 0 0 0 1.65 0l8.58-3.9A1 1 0 0 0 22 12"/><path d="M2 17a1 1 0 0 0 .58.91l8.6 3.91a2 2 0 0 0 1.65 0l8.58-3.9A1 1 0 0 0 22 17"/>`,
  decision: `<path d="M2.7 10.3a2.41 2.41 0 0 0 0 3.41l7.59 7.59a2.41 2.41 0 0 0 3.41 0l7.59-7.59a2.41 2.41 0 0 0 0-3.41l-7.59-7.59a2.41 2.41 0 0 0-3.41 0Z"/>`,
  risk: `<path d="m21.73 18-8-14a2 2 0 0 0-3.48 0l-8 14A2 2 0 0 0 4 21h16a2 2 0 0 0 1.73-3"/><path d="M12 9v4"/><path d="M12 17h.01"/>`,
  priceWatch: `<circle cx="12" cy="12" r="9"/><path d="M12 3v3m9 6h-3m-6 9v-3m-9-6h3"/><circle cx="12" cy="12" r="3"/>`,
  nucleus: `<path d="M20.341 6.484A10 10 0 0 1 10.266 21.85"/><path d="M3.659 17.516A10 10 0 0 1 13.74 2.152"/><circle cx="12" cy="12" r="3"/><circle cx="19" cy="5" r="2"/><circle cx="5" cy="19" r="2"/>`,
};
const ORBIT_LAYOUT = {
  market:[500,60],liquidity:[735,98],activity:[882,230],holder:[854,420],wallet:[699,536],
  developer:[301,536],lineage:[146,420],migration:[118,230],security:[265,98],fusion:[220,304],
  decision:[500,479],risk:[780,304],
};

function nucleusIcon(key){
  const icon=NUCLEUS_ICONS[key];
  return `<svg class="nucleus-icon" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">${icon}</svg>`;
}

let selectedRun=null;
let selectedRunStatus="UNKNOWN";
let userSelectedRun=false;
let selectedTokenId=null;
let dataTimer=null;
let nextRefreshAt=null;
let loadSequence=0;
let activityFilter="ALL";
let latestActivity=null;
let latestTokens=[];
let previousTokenState=new Map();
let previousEventIds=new Set();
let previousPipelineState=new Map();
let selectedDecisionMode="token";
let selectedDetail=null;
let latestEngines=null;
let latestStatus=null;
let hasRenderedActivity=false;
let liveWireSignature="";
const reducedMotion=matchMedia("(prefers-reduced-motion: reduce)");
const motionOff=()=>document.documentElement.dataset.motion==="off";
const runIsLive=()=>selectedRunStatus==="LIVE";

// Motion is presentation only: tweens interpolate between two durable values,
// and decorative movement runs only while the selected run is LIVE.
function setNumberText(selector,text){
  const element=$(selector); const next=String(text);
  const pattern=/^(-?[\d,]+(?:\.\d+)?)(.*)$/;
  const from=pattern.exec(element.textContent.trim()); const to=pattern.exec(next);
  cancelAnimationFrame(element._tween||0);
  if(!from||!to||from[2]!==to[2]||motionOff()){element.textContent=next;return;}
  const start=Number(from[1].replace(/,/g,"")); const end=Number(to[1].replace(/,/g,""));
  if(!Number.isFinite(start)||!Number.isFinite(end)||start===end){element.textContent=next;return;}
  const digits=(to[1].split(".")[1]||"").length; const began=performance.now();
  const step=(now)=>{
    const progress=Math.min(1,(now-began)/700); const eased=1-Math.pow(1-progress,3);
    element.textContent=progress<1
      ? `${(start+(end-start)*eased).toLocaleString(undefined,{minimumFractionDigits:digits,maximumFractionDigits:digits})}${to[2]}`
      : next;
    if(progress<1) element._tween=requestAnimationFrame(step);
  };
  element._tween=requestAnimationFrame(step);
  element.classList.remove("value-changed"); void element.offsetWidth; element.classList.add("value-changed");
}

function drawPath(element,d){
  // Re-draw a series only when its durable values changed.
  if(element.getAttribute("d")===d) return;
  element.setAttribute("d",d);
  element.classList.remove("draw-in"); element.getBoundingClientRect(); element.classList.add("draw-in");
}

const WIRE_ICONS={DISCOVERY:"⌕",EVIDENCE:"◇",PROVIDER:"◉",DECISION:"◆",RISK:"△",OUTCOME:"↗",SYSTEM:"◎",ERROR:"!"};

function renderLiveWire(payload){
  const events=(payload.events||[]).slice(0,24);
  const signature=events.map((event)=>event.event_id).join("|")+`:${runIsLive()}`;
  if(signature===liveWireSignature) return;
  liveWireSignature=signature;
  const track=$("#live-wire");
  if(!events.length){track.innerHTML='<span class="wire-item neutral">No durable events for this run.</span>';track.classList.remove("rolling");return;}
  const items=events.map((event)=>{
    const token=event.token?`${String(event.token).slice(0,4)}…${String(event.token).slice(-4)}`:(event.component||event.source||"system");
    return `<span class="wire-item ${tone(event.status)}"><i aria-hidden="true">${esc(WIRE_ICONS[event.category]||"·")}</i><b>${esc(event.type)}</b><span>${esc(token)}</span>${event.status?`<em>${esc(event.status)}</em>`:""}<time>${esc(shortTime(event.timestamp))}</time></span>`;
  }).join("");
  // The second copy only makes the loop seamless; screen readers get one.
  track.innerHTML=`<span class="wire-set">${items}</span>${runIsLive()?`<span class="wire-set" aria-hidden="true">${items}</span>`:""}`;
  track.style.setProperty("--wire-duration",`${Math.max(30,events.length*4)}s`);
  track.classList.toggle("rolling",runIsLive());
}

// The field follows the Android nucleus: instrument rings, tilted orbits and comets.
const NUCLEUS_TAU = Math.PI * 2;
function nucleusNoise(seed){
  const value=Math.sin(seed*91.783+37.42)*43758.5453;
  return value-Math.floor(value);
}
const NUCLEUS_ORBITS = Array.from({length:17},(_,index)=>({
  radius:74+index*2.37,
  squash:.42+.21*nucleusNoise(index+71),
  tilt:[-.38,.4,.08][index%3]+(nucleusNoise(index+14)-.5)*.21,
  phase:nucleusNoise(index+55)*NUCLEUS_TAU,
  tint:["cyan","blue","violet","blue","cyan","violet"][index%6],
}));
const NUCLEUS_STARS = Array.from({length:56},(_,index)=>[
  (nucleusNoise(index+24)-.5)*312,(nucleusNoise(index+123)-.5)*267,nucleusNoise(index+234),
]);
const nucleus = {canvas:null, context:null, palette:null, visible:false, frame:0, last:0, time:0, rippleAt:-Infinity, token:null};

function nucleusDot(context,x,y,radius,color,alpha){
  context.beginPath();
  context.arc(x,y,radius,0,NUCLEUS_TAU);
  context.fillStyle=color;
  context.globalAlpha=alpha;
  context.fill();
}

function nucleusArc(context,radius,start,end,color,alpha,weight){
  context.beginPath();
  context.arc(0,0,radius,start,end);
  context.strokeStyle=color;
  context.globalAlpha=alpha;
  context.lineWidth=weight;
  context.stroke();
}

function drawNucleusField(context,palette,time){
  nucleusArc(context,125,0,NUCLEUS_TAU,palette.muted,.32,.7);
  nucleusArc(context,110,0,NUCLEUS_TAU,palette.muted,.3,.55);
  context.setLineDash([1.5,4]);
  nucleusArc(context,92,0,NUCLEUS_TAU,palette.muted,.45,.6);
  context.setLineDash([]);
  for(const [start,end] of [[.21,.76],[2.33,2.93],[3.4,3.89],[5.57,6.08]]){
    nucleusArc(context,119,start,end,palette.blue,.45,1);
  }
  for(const major of [false,true]){
    context.beginPath();
    for(let index=0;index<96;index++){
      if((index%8===0)!==major) continue;
      const angle=index*NUCLEUS_TAU/96;
      const x=Math.cos(angle), y=Math.sin(angle), end=major?132:129.3;
      context.moveTo(126*x,126*y);
      context.lineTo(end*x,end*y);
    }
    context.strokeStyle=major?palette.blue:palette.muted;
    context.globalAlpha=major?.52:.32;
    context.lineWidth=major?.8:.52;
    context.stroke();
  }
  for(const [x,y,strength] of NUCLEUS_STARS){
    nucleusDot(context,x,y,.35+.55*strength,palette.muted,.21+.15*Math.sin(strength*18+time*1.1));
  }
}

function drawNucleusOrbits(context,palette,time){
  NUCLEUS_ORBITS.forEach(({radius,squash,tilt,phase,tint},index)=>{
    const angle=tilt+Math.sin(time*.47+phase)*.17;
    const minor=radius*(squash+Math.sin(time*.85+phase)*.052);
    const color=palette[tint];
    const head=(index%2?-time:time)*(.61+index*.013)+phase;
    const highlight=index%3===0;
    const span=.22+(index%5)*.13+(highlight?.23:0);

    context.beginPath();
    context.ellipse(0,0,radius,minor,angle,0,NUCLEUS_TAU);
    context.strokeStyle=color;
    context.globalAlpha=.23+(index%4)*.055;
    context.lineWidth=.72;
    context.stroke();

    context.save();
    context.rotate(angle);
    const x=Math.cos(head)*radius, y=Math.sin(head)*minor;
    const tail=context.createLinearGradient(Math.cos(head-span)*radius,Math.sin(head-span)*minor,x,y);
    tail.addColorStop(0,color+"10");
    tail.addColorStop(.74,color+"94");
    tail.addColorStop(1,color);
    context.beginPath();
    context.ellipse(0,0,radius,minor,0,head-span,head);
    context.globalAlpha=.95;
    context.strokeStyle=tail;
    context.lineWidth=highlight?1.85:1.12;
    context.stroke();
    if(index%2===0) nucleusDot(context,x,y,highlight?1.9:1.15,palette.text,.9);
    context.restore();
  });
}

function drawNucleusSphere(context,palette,time){
  const breathing=.5+.5*Math.sin(time*2.35);
  const ripple=(time-nucleus.rippleAt)/.8;
  if(ripple>=0&&ripple<1){
    const eased=ripple*ripple*(3-2*ripple);
    nucleusArc(context,53+67*eased,0,NUCLEUS_TAU,palette.cyan,.66*(1-ripple),1.6-ripple);
  }
  const halo=context.createRadialGradient(0,0,42,0,0,80);
  halo.addColorStop(0,palette.cyan+"36");
  halo.addColorStop(.55,palette.blue+"1b");
  halo.addColorStop(1,palette.blue+"00");
  nucleusDot(context,0,0,80,halo,1);

  const sphere=context.createRadialGradient(-9,-11,0,-9,-11,62);
  sphere.addColorStop(0,palette.panel3);
  sphere.addColorStop(.74,palette.panel2);
  sphere.addColorStop(1,palette.panel);
  nucleusDot(context,0,0,47,sphere,1);
  context.save();
  context.clip();
  context.beginPath();
  for(let index=-5;index<=5;index++){
    const y=index*7.3;
    context.moveTo(-48,y);
    context.bezierCurveTo(-17,y+index*1.9,17,y+index*1.9,48,y);
  }
  context.strokeStyle=palette.blue;
  context.globalAlpha=.17;
  context.lineWidth=.55;
  context.stroke();
  context.restore();

  nucleusArc(context,47.6,0,NUCLEUS_TAU,palette.cyan,.68,1.05);
  nucleusArc(context,50.5,0,NUCLEUS_TAU,palette.blue,.4,.7);
  nucleusArc(context,54.7,0,NUCLEUS_TAU,palette.blue,.14+breathing*.17,.8);
  const rim=3.67+.17*Math.sin(time*.9);
  nucleusArc(context,47.8,rim,rim+.95,palette.cyan,.34,4);
  nucleusArc(context,47.8,rim,rim+.95,palette.text,.78,1.55);
  nucleusArc(context,48.2,.57,1.44,palette.cyan,.58+breathing*.19,1.5);
}

function drawNucleus(time){
  const {canvas,context,palette}=nucleus;
  if(!context) return;
  const width=canvas.clientWidth, height=canvas.clientHeight;
  if(!width||!height) return;
  const ratio=Math.min(2,window.devicePixelRatio||1);
  const pixelWidth=Math.round(width*ratio), pixelHeight=Math.round(height*ratio);
  if(canvas.width!==pixelWidth||canvas.height!==pixelHeight){
    canvas.width=pixelWidth; canvas.height=pixelHeight;
    canvas.parentElement.style.setProperty("--core-mask", `${47*Math.min(width,height)/314}px`);
  }
  context.setTransform(ratio,0,0,ratio,0,0);
  context.clearRect(0,0,width,height);
  context.translate(width/2,height*.49);
  const scale=Math.min(width,height)/314;
  context.scale(scale,scale);
  drawNucleusField(context,palette,time);
  drawNucleusOrbits(context,palette,time);
  drawNucleusSphere(context,palette,time);
  context.globalAlpha=1;
}

function nucleusCanAnimate(){
  return nucleus.canvas?.isConnected&&nucleus.visible&&!document.hidden&&!motionOff();
}

function stepNucleus(now){
  nucleus.frame=0;
  if(!nucleusCanAnimate()) return;
  if(!nucleus.last||now-nucleus.last>=25){
    if(nucleus.last) nucleus.time+=Math.min(.085,(now-nucleus.last)/1000);
    nucleus.last=now;
    drawNucleus(nucleus.time);
  }
  nucleus.frame=requestAnimationFrame(stepNucleus);
}

function syncNucleus(){
  if(!nucleus.canvas) return;
  const animate=nucleusCanAnimate();
  nucleus.canvas.parentElement?.classList.toggle("animate-causal-links",Boolean(animate&&runIsLive()));
  if(animate){
    if(nucleus.context&&!nucleus.frame) nucleus.frame=requestAnimationFrame(stepNucleus);
  }else{
    cancelAnimationFrame(nucleus.frame);
    nucleus.frame=0;
    nucleus.last=0;
  }
  drawNucleus(motionOff()?0:nucleus.time);
}

const nucleusViewport = new IntersectionObserver(([entry])=>{
  if(entry.target!==nucleus.canvas) return;
  nucleus.visible=entry.isIntersecting;
  syncNucleus();
});
const nucleusSize = new ResizeObserver(()=>syncNucleus());
document.addEventListener("visibilitychange",syncNucleus);

function refreshNucleusPalette(){
  if(!nucleus.canvas) return;
  const style=getComputedStyle(document.documentElement);
  nucleus.palette=Object.fromEntries(Object.entries({
    cyan:"--cyan", blue:"--blue", violet:"--violet", muted:"--muted", text:"--text",
    panel:"--panel", panel2:"--panel-2", panel3:"--panel-3",
  }).map(([key,name])=>[key,style.getPropertyValue(name).trim()]));
  syncNucleus();
}

function mountNucleus(canvas,token){
  cancelAnimationFrame(nucleus.frame);
  nucleusViewport.disconnect();
  nucleusSize.disconnect();
  if(token!==nucleus.token) nucleus.rippleAt=canvas&&nucleus.token&&!motionOff()?nucleus.time:-Infinity;
  Object.assign(nucleus,{canvas,context:canvas?.getContext("2d"),visible:false,frame:0,last:0,token});
  if(!canvas) return;
  canvas.parentElement.querySelectorAll(".orbit-flow").forEach((flow,index)=>{
    flow.style.setProperty("--flow-delay",`${-(index*.67)%3.1}s`);
  });
  refreshNucleusPalette();
  nucleusViewport.observe(canvas);
  nucleusSize.observe(canvas);
}


const runPath = (path,runId=selectedRun) => !runId ? path :
  `${path}${path.includes("?")?"&":"?"}run_id=${encodeURIComponent(runId)}`;

function safeExternalUrl(value){
  if(!value) return null;
  try{
    const url=new URL(String(value));
    return url.protocol==="https:" ? url.href : null;
  }catch(_error){ return null; }
}

function safeImageUrl(value){
  if(!value) return null;
  const raw=String(value).trim();
  if(/^data:image\/(?:png|jpeg|webp|gif);base64,[a-z0-9+/=]+$/i.test(raw)) return raw;
  try{
    const url=new URL(raw,location.origin);
    if(url.origin===location.origin&&url.protocol===location.protocol) return url.href;
    // Provider logos, limited to the hosts the campaign already queries (CSP enforces the same list).
    return url.protocol==="https:"&&LOGO_HOSTS.has(url.hostname) ? url.href : null;
  }catch(_error){ return null; }
}

function gmgnDeepLink(token){
  const chain=String(token?.chain||token?.network||"").toLowerCase();
  const slug={solana:"sol",sol:"sol",ethereum:"eth",eth:"eth",base:"base"}[chain];
  const address=String(token?.address||token?.token_address||token?.id||"").trim();
  if(!slug) return null;
  const valid=slug==="sol" ? /^[1-9A-HJ-NP-Za-km-z]{32,48}$/.test(address) : /^0x[0-9a-fA-F]{40}$/.test(address);
  return valid ? `https://gmgn.ai/${slug}/token/${encodeURIComponent(address)}` : null;
}

function identityBags(token){
  const candidates=[
    token,token?.identity,token?.token_identity,token?.metadata,token?.social,token?.links,
    token?.identity?.social,token?.metadata?.social,
    token?.evidence?.identity?.feature_values,token?.evidence?.social?.feature_values,
    token?.component_panels?.identity?.feature_values,token?.component_panels?.social?.feature_values,
  ];
  return candidates.filter((value)=>value&&typeof value==="object"&&!Array.isArray(value));
}

function firstField(bags,names){
  for(const bag of bags){
    for(const name of names){
      const value=bag[name];
      if(value!==null&&value!==undefined&&value!=="") return value;
    }
  }
  return null;
}

function tokenIdentity(token){
  const bags=identityBags(token);
  const twitterUsername=firstField(bags,["twitter_username","x_username"]);
  const telegramUsername=firstField(bags,["telegram_username"]);
  const handleUrl=(base,value) => {
    const handle=String(value||"").replace(/^@/,"");
    return /^[A-Za-z0-9_]{1,64}$/.test(handle) ? `${base}${encodeURIComponent(handle)}` : null;
  };
  return {
    name:firstField(bags,["name","token_name","base_token_name"]),
    symbol:firstField(bags,["symbol","token_symbol","base_token_symbol"]),
    logo:safeImageUrl(firstField(bags,["logo_url","logo","image_url","image"])),
    website:safeExternalUrl(firstField(bags,["website_url","website","homepage"])),
    x:safeExternalUrl(firstField(bags,["x_url","twitter_url"]))||handleUrl("https://x.com/",twitterUsername),
    telegram:safeExternalUrl(firstField(bags,["telegram_url","telegram"]))||handleUrl("https://t.me/",telegramUsername),
    gmgn:safeExternalUrl(firstField(bags,["gmgn_url","gmgn"]))||gmgnDeepLink(token),
    source:firstField(bags,["launchpad","launchpad_name","source_name","token_source","source"]),
  };
}

function tokenLabel(token){
  const identity=tokenIdentity(token);
  return identity.symbol||identity.name||token.token||"UNKNOWN";
}

function initials(token){
  const label=tokenLabel(token).replace(/[^A-Za-z0-9]/g,"").slice(0,2).toUpperCase();
  return label||"?";
}

function avatar(token,large=false){
  const identity=tokenIdentity(token);
  const image=identity.logo?`<img src="${esc(identity.logo)}" alt="" loading="lazy" referrerpolicy="no-referrer" data-token-logo>`:"";
  return `<span class="${large?"hero-avatar":"token-avatar"}" aria-hidden="true"><span class="avatar-fallback">${esc(initials(token))}</span>${image}</span>`;
}

function identityLinks(token){
  const identity=tokenIdentity(token);
  const links=[
    ["WEB",identity.website,"Official website"],["X",identity.x,"X profile"],
    ["TG",identity.telegram,"Telegram"],["GMGN",identity.gmgn,"Open token in GMGN"],
  ].filter(([,url])=>url);
  if(!links.length) return '<span class="identity-unavailable">SOCIAL METADATA NOT AVAILABLE</span>';
  return links.map(([label,url,title])=>
    `<a href="${esc(url)}" target="_blank" rel="noopener noreferrer" title="${esc(title)}" aria-label="${esc(title)}">${esc(label)}</a>`
  ).join("");
}

function identityBadges(token){
  const identity=tokenIdentity(token);
  const values=[token.chain,token.network,identity.source,token.gmgn_enriched?"GMGN ENRICHED":null].filter(Boolean);
  return values.map((value)=>chip(value,String(value).includes("GMGN")?"enriched":"identity-badge")).join("");
}

function attachLogoFallbacks(){
  $$("[data-token-logo]").forEach((image)=>image.addEventListener("error",()=>image.remove(),{once:true}));
}

function setConnection(state,message){
  const element=$("#connection-state");
  element.className=`connection-state ${tone(state)}`;
  element.innerHTML=`<i aria-hidden="true"></i>${esc(message)}`;
}

// The in-campaign readiness summary only gates on inputs existing; the
// calibration_readiness_reassessment_v2 report is the only verdict.
const CAMPAIGN_READINESS_SCHEMA = "m3m3-prospective-calibration-readiness/v1";

function readinessSource(readiness){
  const schema=String(readiness?.source_schema_version||"");
  if(!schema) return "none";
  return schema===CAMPAIGN_READINESS_SCHEMA ? "campaign" : "reassessment";
}

function pulseSpark(selector,values){
  const element=$(selector); const numeric=values.filter((value)=>value!==null);
  element.classList.toggle("no-series",numeric.length<2);
  if(numeric.length<2){element.innerHTML="";return;}
  if(!element.firstElementChild) element.innerHTML='<path pathLength="1"></path>';
  drawPath(element.firstElementChild,sparkPath(values.map((value)=>value??NaN),120,26,2));
}

function renderModeChips(status){
  const chips=[[status.run_status||"UNKNOWN",tone(status.run_status)]];
  if(status.shadow_only===true) chips.push(["SHADOW","good"]);
  if(status.execution_enabled===false) chips.push(["READ-ONLY","good"]);
  $("#mode-chips").innerHTML=chips.map(([label,toneName])=>`<span class="mode-chip ${toneName}">${esc(label)}</span>`).join("");
}

function renderPriceWatch(report){
  const badge=$("#price-watch-status"), context=$("#price-watch-context"), metrics=$("#price-watch-metrics");
  const provider=report?.provider==="coingecko-demo"?"CoinGecko Demo":report?.provider==="synthetic-fixture"?"Test fixture":"";
  const recorded=report?.status==="REPORTED";
  badge.textContent=recorded?"REPORT AVAILABLE":report?.status==="DISABLED"?"INACTIVE":report?.status==="AWAITING_REPORT"?"AWAITING REPORT":"NO DATA";
  badge.className=`state-badge ${recorded?"good":"neutral"}`;
  const asOf=recorded?`Updated ${readableTime(report.as_of_utc)}`:"";
  context.textContent=recorded?[provider,asOf].filter(Boolean).join(" · "):
    report?.status==="DISABLED"?"Price follow-up was disabled for this run.":
    report?.status==="AWAITING_REPORT"?"Waiting for the first price follow-up report.":
    report?"No price follow-up report for this run.":"Select a run to see price follow-up.";
  metrics.classList.toggle("hidden",!recorded);
  metrics.innerHTML=recorded?[
    ["Horizons with price ≤60 s",report.covered_horizons_60s],
    ["Horizons with price ≤120 s",report.covered_horizons_120s],
    ["Outstanding horizons",report.outstanding_horizons],
    ["Requests reserved",report.requests_reserved_total],
  ].map(([label,value])=>`<div><dt>${esc(label)}</dt><dd>${esc(fmtCount(value))}</dd></div>`).join(""):"";
}

function renderStatus(status, analytics, readiness){
  latestStatus=status;
  renderPriceWatch(status.admitted_token_watch||{status:"UNAVAILABLE"});
  // The run lifecycle is the operational state; the runtime state store is
  // deliberately not opened while a run is LIVE, so its absence is not a fault.
  const runState=status.run_status||status.system_status;
  $("#system-status").textContent=fmt(runState);
  $("#system-status").className=tone(runState);
  const runtimeNote=status.run_status==="LIVE"&&status.system_status==="UNAVAILABLE"
    ? "runtime state not read while LIVE" : `runtime state ${fmt(status.system_status)}`;
  $("#runtime-state").textContent=runtimeNote;
  const scope=status.chain_scope?.length===1&&status.chain_scope[0]==="solana"?" · Solana only":"";
  $("#run-id").textContent=`${status.run_status||"UNKNOWN"} · ${status.run_id}${scope}`;
  renderModeChips(status);
  setNumberText("#candidate-rate",fmt(analytics.rates?.candidates_per_minute,2));
  setNumberText("#decision-rate",fmt(analytics.rates?.decisions_per_minute,2));
  const series=analytics.series||[];
  pulseSpark("#candidate-spark",series.map((item)=>numberValue(item.candidates)));
  pulseSpark("#decision-spark",series.map((item)=>numberValue(item.decisions)));
  pulseSpark("#error-spark",series.map((item)=>numberValue(item.errors)));
  $("#pending-failed").textContent=`${fmtCount(status.counts?.pending)} / ${fmtCount(status.counts?.failed)}`;
  $("#ledger-replay").textContent=`${fmt(status.ledger_status)} / ${fmt(status.replay_status)}`;
  const certification=$("#close-certification");
  certification.hidden=!status.certification_verdict;
  certification.textContent=status.certification_verdict
    ? [`Certification ${status.certification_verdict}`, status.certification_summary].filter(Boolean).join(" | ")
    : "";
  certification.className=tone(status.certification_verdict);
  if(status.independent_replay==="ERROR") certification.className=tone("ERROR");
  setNumberText("#decision-count",`${fmtCount(status.counts?.decisions)} decisions`);
  const source=readinessSource(readiness);
  $("#readiness-label").textContent=source==="campaign"?"READINESS · CAMPAIGN PROGRESS":"READINESS";
  $("#readiness-verdict").textContent=fmt(status.readiness_verdict);
  $("#readiness-verdict").className=source==="campaign"?"neutral":tone(status.readiness_verdict);
  const blockers=numberValue(status.blocker_count);
  $("#blocker-pips").innerHTML=blockers===null?"":Array.from({length:Math.min(blockers,12)},()=>"<i></i>").join("");
  $("#blocker-count").textContent=source==="campaign"
    ? `not a verdict · ${fmtCount(status.blocker_count)} blockers`
    : `${source==="reassessment"?"v2 reassessment · ":""}${fmtCount(status.blocker_count)} blockers`;
  $("#blockers-heading").textContent=source==="campaign"?"Campaign progress blockers (not a readiness verdict)":"Readiness blockers";
  $("#last-update").textContent=`durable ${readableTime(status.run_last_activity_at)}`;
  $("#safety-flags").textContent=`execution ${fmt(status.execution_enabled)} · shadow ${fmt(status.shadow_only)}`;
  $("#frontier").innerHTML=
    key("generation",status.frontier?.generation)+key("lifecycle",status.frontier?.lifecycle_state||status.frontier?.final_frozen)+
    key("members",status.frontier?.durable_trigger_count??status.frontier?.pending_members)+key("ledger / replay",`${fmt(status.ledger_status)} / ${fmt(status.replay_status)}`);
  $("#heartbeat").classList.toggle("live",status.run_status==="LIVE");
  $("#pulse-panel").classList.toggle("is-live",status.run_status==="LIVE");
}

function successRatio(provider){
  if(provider.successes==null) return null;
  const attempts=Number(provider.requests??provider.attempts); const successes=Number(provider.successes);
  return Number.isFinite(attempts)&&attempts>0&&Number.isFinite(successes) ? Math.max(0,Math.min(1,successes/attempts)) : null;
}

function renderProviders(payload, analytics){
  // Latency is only persisted in the analytics provider rollup; join by name.
  const latency=new Map((analytics?.providers||[]).map((item)=>[item.provider,item]));
  latestProviders=payload;
  const providers=(payload.providers||[]).map((provider)=>{
    const rollup=latency.get(provider.provider_name)||{};
    return {...provider,latency_p50_seconds:provider.latency_p50_seconds??rollup.latency_p50_seconds,latency_p95_seconds:provider.latency_p95_seconds??rollup.latency_p95_seconds};
  });
  $("#provider-pulse").innerHTML=providers.map((provider)=>{
    const ratio=successRatio(provider);
    return `<span class="provider-chip ${tone(provider.status)}"><b>${esc(provider.provider_name)}</b>`+
      `${ratio===null?"<em>N/A</em>":`<meter min="0" max="1" value="${esc(ratio)}" aria-label="${esc(provider.provider_name)} success ratio"></meter><em>${esc(pct(ratio))}</em>`}</span>`;
  }).join("");
  const providerDetails=providers.length ? providers.map((provider)=>{
    const ratio=successRatio(provider);
    return `<div class="provider-row"><span class="provider-beacon ${tone(provider.status)}" aria-hidden="true"></span>`+
      `<div class="provider-identity"><strong>${esc(provider.provider_name)}</strong><small>last ${esc(shortTime(provider.last_success_at_utc))}</small></div>`+
      `<span class="state-badge ${tone(provider.status)}">${esc(provider.status)}</span>`+
      `<div class="provider-meter">${ratio===null?'<span>success ratio N/A</span>':`<meter min="0" max="1" value="${esc(ratio)}" aria-label="${esc(provider.provider_name)} success ratio"></meter><span>${esc(pct(ratio))} success</span>`}</div>`+
      `<small>${esc(fmt(provider.requests??provider.attempts))} requests · ${esc(fmt(provider.successes))} ok · ${esc(fmt(provider.failures))} fail</small>`+
      (provider.provider_name===COINGECKO_DEMO_PROVIDER
        ? `<small>Horizons covered · ≤60 s ${esc(fmt(provider.covered_horizons_60s))} · ≤120 s ${esc(fmt(provider.covered_horizons_120s))} · last observation ${esc(shortTime(provider.last_observation_at_utc))}</small>`
        : "")+
      (provider.campaign_requests_per_minute==null?"":`<small>Campaign budget ${esc(fmt(provider.campaign_requests_per_minute))} req/min</small>`)+
      `<small>${esc(fmt(provider.rate_limits))} rate limit · ${provider.latency_p50_seconds!==null&&provider.latency_p50_seconds!==undefined?`${esc(fmt(provider.latency_p50_seconds*1000,0))}ms p50`:"latency N/A"}${provider.latency_p95_seconds!==null&&provider.latency_p95_seconds!==undefined?` · ${esc(fmt(provider.latency_p95_seconds*1000,0))}ms p95`:""}</small></div>`;
  }).join("") :
    '<div class="empty-state">No provider health persisted for this run.</div>';
  const coinGeckoSetup=providers.some((provider)=>String(provider.provider_name).toLowerCase()===COINGECKO_DEMO_PROVIDER)
    ? "" : '<div class="provider-row"><span class="provider-beacon neutral" aria-hidden="true"></span>'+
      '<div class="provider-identity"><strong>CoinGecko Demo</strong><small>Price watch pending validation</small></div>'+
      '<span class="state-badge neutral">NO DATA</span><a href="#settings-secrets" class="inline-link">API key settings</a></div>';
  $("#providers").innerHTML=providerDetails+coinGeckoSetup;
  $("#evidence-queue").textContent=`queue ${fmtCount(payload.evidence_queue?.pending)} · attempts ${fmtCount(payload.evidence_queue?.acquisition_attempts)}`;
}

function tokenFingerprint(token){
  return JSON.stringify({decision:token.analytical_decision,risk:token.risk_verdict,gmgn:token.gmgn_enriched,components:token.component_statuses,identity:tokenIdentity(token)});
}

function populateTokenFilters(filters){
  const chain=$("#chain-filter"); const decision=$("#decision-filter");
  const currentChain=chain.value; const currentDecision=decision.value;
  const chains=(filters?.chains||[]).map((value)=>String(value).toUpperCase());
  const decisions=(filters?.decisions||[]).map((value)=>String(value).toUpperCase());
  chain.innerHTML='<option value="ALL">All chains</option>'+chains.map((value)=>`<option value="${esc(value)}">${esc(value)}</option>`).join("");
  decision.innerHTML='<option value="ALL">All decisions</option>'+decisions.map((value)=>`<option value="${esc(value)}">${esc(value)}</option>`).join("");
  chain.value=chains.includes(currentChain)?currentChain:"ALL";
  decision.value=decisions.includes(currentDecision)?currentDecision:"ALL";
}

function tokenSeries(token){
  const candidates=[token?.market?.price_series,token?.market?.sparkline,token?.price_series,token?.series];
  const raw=candidates.find((value)=>Array.isArray(value)&&value.length>1);
  if(!raw) return [];
  return raw.map((item)=>numberValue(typeof item==="number"?item:item?.value??item?.price_usd)).filter((value)=>value!==null).slice(-24);
}

function tokenSparkline(token){
  const values=tokenSeries(token);
  if(values.length<2) return '<span class="spark-unavailable">NO SERIES</span>';
  return `<svg class="token-spark" viewBox="0 0 96 24" role="img" aria-label="Observed token price series"><path d="${sparkPath(values,96,24,2)}"></path></svg>`;
}

function componentRail(statuses){
  return [["H",statuses.holder],["W",statuses.wallet],["D",statuses.developer],["S",statuses.security]].map(([label,status])=>
    `<span class="component-pip ${tone(status)}" title="${esc(`${label} ${status||"MISSING"}`)}"><b>${label}</b><i aria-hidden="true"></i><span class="sr-only">${esc(status||"MISSING")}</span></span>`
  ).join("");
}

function paintTokens(){
  const nextState=new Map();
  const valuation=(label,value,basis)=>`<span class="token-stat" title="${esc(basis||"")}"><span>${label}</span>`+
    `<strong>${esc(compactMoney(value))}</strong>${basis?`<small>${esc(basis)}</small>`:""}</span>`;
  $("#feed-count").textContent=fmt(latestTokens.length);
  $("#token-feed").innerHTML=latestTokens.map((token,index)=>{
    const prior=previousTokenState.get(token.id);
    const fingerprint=tokenFingerprint(token); nextState.set(token.id,fingerprint);
    const isNew=!previousTokenState.has(token.id);
    const wasEnriched=prior ? JSON.parse(prior).gmgn : false;
    const enrichedNow=Boolean(token.gmgn_enriched);
    const transient=isNew?"transient-new":(!wasEnriched&&enrichedNow?"transient-enriched":"");
    const statuses=token.component_statuses||{}; const identity=tokenIdentity(token);
    const selected=token.id===selectedTokenId;
    const gmgn=identity.gmgn;
    const rank=String(index+1).padStart(2,"0");
    return `<article class="token-card feed-row ${transient}" role="option" tabindex="0" aria-selected="${selected}" data-token="${esc(encodeURIComponent(token.id))}">`+
      `<div class="token-primary"><span class="feed-rank" aria-hidden="true">${esc(rank)}</span>${avatar(token)}<span class="token-name"><strong>${esc(identity.symbol||identity.name||token.token||"UNKNOWN")}</strong>`+
      `<small>${esc(identity.name&&identity.name!==identity.symbol?identity.name:"IDENTITY PARTIAL")}</small><code>${esc(token.token)} · ${esc(token.chain)}</code></span>`+
      `<span class="token-stat stat-liquidity"><strong>${esc(compactMoney(token.market?.liquidity_usd))}</strong><span>liquidity</span></span>`+
      `<span class="token-score"><strong>${esc(fmt(token.aggregate_score,1))}</strong>${confidenceBar(token.confidence)||'<span class="spark-unavailable">conf N/A</span>'}</span>`+
      `<span class="decision-badge ${tone(token.analytical_decision)}">${esc(token.analytical_decision||"UNAVAILABLE")}</span>`+
      `<span class="token-age" title="pool age at evaluation">${esc(poolAge(token))}</span></div>`+
      `<div class="token-valuations">${valuation("Market cap",token.market?.market_cap_usd,token.market?.market_cap_basis)}`+
      `${valuation("FDV",token.market?.fdv_usd,token.market?.fdv_basis)}</div>`+
      `<div class="token-foot"><span class="risk-tag ${tone(token.risk_verdict)}">risk ${esc(token.risk_verdict||"UNAVAILABLE")}</span><span class="feed-time">${esc(shortTime(token.timestamp))}${token.evaluation_count==null?"":` · ${esc(fmt(token.evaluation_count))} evaluations`}</span>${tokenSparkline(token)}</div>`+
      `<div class="token-foot"><span class="component-rail" aria-label="Component states">${componentRail(statuses)}</span>`+
      `<span class="token-meta">${chip(token.availability)}${chip(`cov ${pct(token.coverage)}`)}${enrichedNow?chip("GMGN","enriched"):""}${isNew?chip("NEW","new-chip"):""}</span>`+
      `${gmgn?`<a class="feed-external" href="${esc(gmgn)}" target="_blank" rel="noopener noreferrer" aria-label="Open ${esc(tokenLabel(token))} in GMGN">GMGN ↗</a>`:""}</div></article>`;
  }).join("")||'<div class="empty-state">No durable candidates match this view.</div>';
  previousTokenState=new Map([...previousTokenState,...nextState]);
  $$("[data-token]").forEach((element)=>{
    element.addEventListener("click",(event)=>{if(!event.target.closest("a")) selectToken(decodeURIComponent(element.dataset.token));});
    element.addEventListener("keydown",(event)=>{if((event.key==="Enter"||event.key===" ")&&!event.target.closest("a")){event.preventDefault();selectToken(decodeURIComponent(element.dataset.token));}});
  });
  attachLogoFallbacks();
}

function renderTokens(payload){
  latestTokens=payload.tokens||[];
  populateTokenFilters(payload.filters); paintTokens();
  if(!selectedTokenId&&latestTokens.length) selectToken(latestTokens[0].id);
  if(selectedTokenId&&!latestTokens.some((token)=>token.id===selectedTokenId)&&latestTokens.length) selectToken(latestTokens[0].id);
}

function nodePayload(detail,keyName){
  if(keyName==="market"&&detail.component_panels?.market) return detail.component_panels.market;
  if(keyName==="market"&&detail.market&&Object.values(detail.market).some((value)=>value!==null&&value!==undefined)) return {status:"AVAILABLE",provider:detail.provider||"market",observed_at:detail.freshness,reason_codes:[],feature_values:detail.market};
  if(keyName==="liquidity"){
    const signal=detail.signal_components?.liquidity;
    if(signal) return {status:signal.status==="VALUE"?"AVAILABLE":signal.status,provider:"signal_components",observed_at:detail.timestamp,reason_codes:[],feature_values:{liquidity_usd:signal.value},value:signal.value};
    if(detail.market?.liquidity_usd!==null&&detail.market?.liquidity_usd!==undefined) return {status:"AVAILABLE",provider:detail.provider||"market",observed_at:detail.freshness,reason_codes:[],feature_values:{liquidity_usd:detail.market.liquidity_usd},value:detail.market.liquidity_usd};
  }
  if(keyName==="fusion") return {status:detail.fusion&&Object.keys(detail.fusion).length?"AVAILABLE":"UNAVAILABLE",provider:"fusion",observed_at:detail.timestamp,reason_codes:[],feature_values:{version:detail.fusion?.fusion_version}};
  if(keyName==="decision") return {status:detail.analytical_decision||"UNAVAILABLE",provider:"decision_policy",observed_at:detail.timestamp,reason_codes:detail.reason_codes||[],feature_values:{score:detail.aggregate_score,confidence:detail.confidence}};
  if(keyName==="risk") return {status:detail.risk_verdict||"UNAVAILABLE",provider:"risk_policy",observed_at:detail.timestamp,reason_codes:detail.reason_codes||[],feature_values:{}};
  return detail.component_panels?.[keyName]||detail.evidence?.[keyName]||{status:"MISSING",reason_codes:["EVIDENCE_NOT_AVAILABLE"],feature_values:{}};
}

function nodeValue(node){
  if(node.value!==null&&node.value!==undefined) return fmt(node.value,3);
  if(node.score!==null&&node.score!==undefined) return fmt(node.score,3);
  if(node.quality!==null&&node.quality!==undefined) return `q ${fmt(node.quality,2)}`;
  const values=node.feature_values||{};
  const first=Object.entries(values).find(([,value])=>["string","number","boolean"].includes(typeof value));
  return first?`${first[0]} ${fmt(first[1],2)}`:"N/A";
}

function presentStatus(value){
  const state=String(value||"").toUpperCase();
  return Boolean(state)&&!/MISSING|UNAVAILABLE|PENDING|DISABLED|NOT_AVAILABLE/.test(state);
}

function explicitTokenEdges(detail,nodes){
  const edges=[]; const known=new Set(nodes.map((node)=>node.key));
  const candidates=[detail.graph?.edges,detail.causal_graph?.edges,detail.causal_edges,detail.edges].find(Array.isArray)||[];
  candidates.forEach((edge)=>{
    const source=String(edge.source||edge.from||edge.parent||"").toLowerCase();
    const target=String(edge.target||edge.to||edge.child||"").toLowerCase();
    if(known.has(source)&&known.has(target)) edges.push([source,target,"persisted"]);
  });
  const fusion=nodes.find((node)=>node.key==="fusion");
  Object.entries(detail.signal_components||{}).forEach(([name,signal])=>{
    const keyName=String(name).toLowerCase();
    if(known.has(keyName)&&presentStatus(signal?.status)&&presentStatus(fusion?.status)) edges.push([keyName,"fusion","signal_component"]);
  });
  const decision=nodes.find((node)=>node.key==="decision"); const risk=nodes.find((node)=>node.key==="risk");
  if(presentStatus(fusion?.status)&&presentStatus(decision?.status)) edges.push(["fusion","decision","fusion_decision"]);
  if(presentStatus(decision?.status)&&presentStatus(risk?.status)) edges.push(["decision","risk","decision_risk"]);
  return [...new Map(edges.map((edge)=>[`${edge[0]}>${edge[1]}`,edge])).values()];
}

function orbitEvidenceTone(status){
  const statusTone=tone(status);
  return statusTone==="good"?"solid":statusTone==="warn"?"dashed":"dotted";
}

function orbitEdgePath(source,target,index){
  const [sx,sy]=ORBIT_LAYOUT[source], [tx,ty]=ORBIT_LAYOUT[target];
  const dx=tx-sx, dy=ty-sy;
  const length=Math.hypot(dx,dy);
  if(!length) return `M${sx-19} ${sy-12} C${sx-80} ${sy-90} ${sx+80} ${sy-90} ${sx+19} ${sy-12}`;
  const unitX=dx/length, unitY=dy/length;
  const inset=Math.min(length*.23,42);
  const bend=(index%2===0?1:-1)*Math.min(length*.15,36);
  return `M${sx+unitX*inset} ${sy+unitY*inset}
    C${sx+dx*.33-unitY*bend} ${sy+dy*.33+unitX*bend},
     ${sx+dx*.72+unitY*bend*.3} ${sy+dy*.72-unitX*bend*.3},
     ${tx-unitX*inset} ${ty-unitY*inset}`;
}

function orbitEdges(edges,byKey){
  // Only links already present in the causal graph are rendered.
  const paths=edges.map(([source,target,relation],index)=>{
    const path=orbitEdgePath(source,target,index);
    const evidence=orbitEvidenceTone(byKey.get(source).status);
    const flow=evidence==="dotted"?"":`<path class="orbit-flow" d="${path}" pathLength="100"></path>`;
    return `<g class="orbit-beam evidence-${evidence}"><path class="orbit-edge-glow" d="${path}"></path>
      <path class="orbit-edge" d="${path}" data-relation="${esc(relation)}" marker-end="url(#orbit-arrow)"></path>${flow}</g>`;
  }).join("");
  return `<svg class="orbit-edges" viewBox="0 0 1000 620" preserveAspectRatio="none" aria-hidden="true"><defs><marker id="orbit-arrow" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="5" markerHeight="5" orient="auto"><path d="M 0 0 L 10 5 L 0 10 z"></path></marker></defs>${paths}</svg>`;
}

function orbitNode(node,changed){
  const provider=Array.isArray(node.payload.provider)?node.payload.provider.join(", "):node.payload.provider||node.payload.source||"source N/A";
  return `<article class="orbit-node component-${esc(node.key)} evidence-${orbitEvidenceTone(node.status)} ${changed?"changed":""}" data-node="${esc(node.key)}" tabindex="0" title="${esc(node.reasons.join(" \u00b7 ")||`${node.label} ${node.status}`)}">`+
    `<span class="orbit-icon">${nucleusIcon(node.key)}</span><span class="orbit-copy"><strong>${esc(node.label)}</strong>`+
    `<b class="${tone(node.status)}">${esc(node.status)}</b><small class="sr-only">${esc(nodeValue(node.payload))} \u00b7 ${esc(provider)}</small></span></article>`;
}

function renderTokenHeader(detail){
  const identity=tokenIdentity(detail); const label=tokenLabel(detail); const insights=detail.insights||{};
  $("#decision-state").textContent=fmt(detail.analytical_decision);
  $("#decision-state").className=`state-badge ${tone(detail.analytical_decision)}`;
  $("#selected-token-summary").className="selected-token";
  $("#selected-token-summary").innerHTML=
    `<div class="identity-hero">${avatar(detail,true)}<div class="identity-title"><h3>${esc(identity.name||label)} ${identity.symbol&&identity.symbol!==identity.name?`<span>· $${esc(identity.symbol)}</span>`:""}</h3><code title="${esc(detail.address)}">${esc(detail.token||detail.address)}</code><small>age ${esc(poolAge(detail))} · evaluated ${esc(shortTime(detail.timestamp))}</small><div class="identity-badges">${identityBadges(detail)}</div></div><div class="identity-links">${identityLinks(detail)}</div></div>`+
    `<div class="why-metrics">${whyMetric("decision",fmt(detail.analytical_decision),tone(detail.analytical_decision))}`+
    `${whyMetric("confidence",fmt(detail.confidence,2),"",confidenceBar(detail.confidence))}${whyMetric("score",fmt(detail.aggregate_score,2))}`+
    `${whyMetric("risk",fmt(detail.risk_verdict),tone(detail.risk_verdict))}${whyMetric("coverage",pct(detail.coverage))}`+
    `${whyMetric("age",poolAge(detail))}${whyMetric("last update",shortTime(detail.timestamp))}</div>`+
    `<div class="selected-token-grid header-market">${key(detail.market?.market_cap_basis?.includes("circulating supply")?"Market cap (circulating)":"Market cap (provider)",money(detail.market?.market_cap_usd))}${key("FDV (fully diluted supply)",money(detail.market?.fdv_usd))}${key("Liquidity",money(detail.market?.liquidity_usd))}`+
    `${key("volume 24h",money(detail.market?.volume_24h_usd))}${key("holders",detail.market?.holder_count??insights.holder_count)}</div>`;
  attachLogoFallbacks();
}

function whyMetric(label,value,toneName="",extra=""){
  return `<div class="why-metric"><span>${esc(label)}</span><strong class="${esc(toneName)}">${esc(value)}</strong>${extra}</div>`;
}

function confidenceBar(value){
  // Only draw a bar for a value already on the contract's 0..1 scale.
  const number=numberValue(value);
  return number===null||number<0||number>1 ? "" : `<meter min="0" max="1" value="${esc(number)}" aria-label="confidence"></meter>`;
}

const WHY_LEFT = ["market","liquidity","activity","holder","wallet"];
const WHY_RIGHT = ["developer","lineage","migration","security","fusion"];

function sideCardValue(detail,node){
  const value=(amount,label="",exact="")=>`<div class="why-card-value"${exact?` title="${esc(exact)}"`:""}><b>${esc(amount)}</b>${label?`<span>${esc(label)}</span>`:""}</div>`;
  if(node.key==="market") return (
    value(compactMoney(detail.market?.market_cap_usd),"Market cap",detail.market?.market_cap_basis||money(detail.market?.market_cap_usd))+
    value(compactMoney(detail.market?.fdv_usd),"FDV",detail.market?.fdv_basis||"")+
    value(compactMoney(detail.market?.volume_24h_usd),"24h volume",money(detail.market?.volume_24h_usd))
  );
  if(node.key==="liquidity"){
    const market=detail.market||{};
    const evidence=[money(market.liquidity_usd),market.liquidity_basis,market.pool_address,market.observed_at_utc].filter(Boolean).join(" · ");
    return value(compactMoney(market.liquidity_usd),"Liquidity",evidence);
  }
  if(node.key==="holder"){
    const holders=detail.market?.holder_count??detail.insights?.holder_count;
    const top10=detail.insights?.top10_concentration;
    return value(fmt(holders),"Holders")+(top10===null||top10===undefined?"":value(fmt(top10,2),"Top 10"));
  }
  return value(nodeValue(node.payload));
}

function sideCard(detail,node){
  const quality=numberValue(node.payload.quality);
  const provider=Array.isArray(node.payload.provider)?node.payload.provider.join(", "):node.payload.provider||node.payload.source||"source N/A";
  return `<article class="why-card component-${esc(node.key)}" data-side-node="${esc(node.key)}">`+
    `<header><span>${esc(node.label)}</span>${nucleusIcon(node.key)}</header>`+
    `<strong class="${tone(node.status)}">${esc(node.status)}</strong>${sideCardValue(detail,node)}`+
    `${quality!==null&&quality>=0&&quality<=1?`<meter min="0" max="1" value="${esc(quality)}" aria-label="${esc(node.label)} quality"></meter><small title="${esc(provider)}">Quality ${esc(fmt(quality,2))} · ${esc(provider)}</small>`:`<small title="${esc(provider)}">${esc(provider)}</small>`}`+
    `</article>`;
}

function renderTokenOrbit(detail){
  renderTokenHeader(detail);
  const nextPipeline=new Map(); const nodes=[]; const changedKeys=new Set();
  const trace=PIPELINE.map(([keyName,labelName])=>{
    const node=nodePayload(detail,keyName); const status=node.status||node.evidence_status||"MISSING";
    const provider=Array.isArray(node.provider)?node.provider.join(", "):node.provider||node.source||"N/A";
    const fingerprint=JSON.stringify({status,value:nodeValue(node),provider}); nextPipeline.set(keyName,fingerprint);
    const changed=previousPipelineState.has(keyName)&&previousPipelineState.get(keyName)!==fingerprint;
    if(changed) changedKeys.add(keyName);
    const reasons=node.reason_codes||node.why||[];
    nodes.push({key:keyName,label:labelName,payload:node,status,reasons});
    return `<div class="trace-row"><strong>${esc(labelName)}</strong><span class="${tone(status)}">${esc(status)}</span><small>${esc(provider)}</small><small>${esc(shortTime(node.observed_at||node.freshness||node.materialized_at))}</small></div>`;
  }).join("");
  const edges=explicitTokenEdges(detail,nodes), label=tokenLabel(detail);
  const graph=$("#decision-pipeline");
  graph.classList.remove("system-orbit","is-live");
  graph.classList.add("orbit-canvas","why-layout");
  const byKey=new Map(nodes.map((node)=>[node.key,node]));
  const side=(keys,name)=>`<div class="why-side why-side-${name}">${keys.map((keyName)=>sideCard(detail,byKey.get(keyName))).join("")}</div>`;
  const tokenLogo=tokenIdentity(detail).logo?avatar(detail):"";
  graph.innerHTML=side(WHY_LEFT,"left")+
    `<div class="orbit-stage"><canvas class="nucleus-canvas" aria-hidden="true"></canvas>`+
    orbitEdges(edges,byKey)+nodes.map((node)=>orbitNode(node,changedKeys.has(node.key))).join("")+
    `<div class="core-center">${tokenLogo}<strong title="${esc(label)}">${esc(label)}</strong><small>${esc(detail.analytical_decision||"UNAVAILABLE")} \u00b7 ${esc(detail.risk_verdict||"UNAVAILABLE")}</small><i>${esc(edges.length)} causal links</i></div></div>`+
    side(WHY_RIGHT,"right");
  $("#decision-trace").innerHTML=trace;
  graph.querySelectorAll(".orbit-node").forEach((node)=>{
    const [x,y]=ORBIT_LAYOUT[node.dataset.node];
    node.style.setProperty("--node-x",`${x/10}%`);
    node.style.setProperty("--node-y",`${y/6.2}%`);
  });
  graph.querySelector(".core-center img")?.addEventListener("error",(event)=>{
    event.currentTarget.parentElement.remove();
  },{once:true});
  mountNucleus(graph.querySelector(".nucleus-canvas"),`${selectedRun}:${selectedTokenId}`);
  previousPipelineState=nextPipeline;
  $("#decision-reasons").innerHTML=(detail.reason_codes||[]).map((reason)=>`<span>${esc(reason)}</span>`).join("")||'<span>NO DURABLE REASON CODES</span>';
  $("#decision-provenance").textContent=JSON.stringify({
    evaluation_id:detail.evaluation_id,ledger_entry_id:detail.ledger_entry_id,
    timestamp:detail.timestamp,provenance:detail.provenance,providers:detail.provider,
  },null,2);
}

function renderSystemOrbit(){
  mountNucleus(null,null);
  const payload=latestEngines||{engines:[]}; const engines=payload.engines||[]; const status=latestStatus||{};
  const points=new Map();
  engines.forEach((engine,index)=>{const angle=-Math.PI/2+(index/Math.max(engines.length,1))*Math.PI*2;points.set(engine.engine_id,[500+Math.cos(angle)*390,310+Math.sin(angle)*238]);});
  const edges=[];
  engines.forEach((engine)=>(engine.dependencies||[]).forEach((dependency)=>{if(points.has(dependency)) edges.push([dependency,engine.engine_id]);}));
  const edgeSvg=edges.map(([source,target])=>{const a=points.get(source);const b=points.get(target);return `<line x1="${a[0].toFixed(1)}" y1="${a[1].toFixed(1)}" x2="${b[0].toFixed(1)}" y2="${b[1].toFixed(1)}" marker-end="url(#system-arrow)"></line>`;}).join("");
  const nodeSvg=engines.map((engine)=>{const point=points.get(engine.engine_id);return `<g class="system-orbit-node ${tone(engine.state)}" transform="translate(${point[0].toFixed(1)} ${point[1].toFixed(1)})"><circle r="29"></circle><text class="system-node-name" text-anchor="middle" y="-3">${esc(String(engine.name||engine.engine_id).slice(0,17))}</text><text class="system-node-state" text-anchor="middle" y="12">${esc(engine.state)}</text></g>`;}).join("");
  const counts=engines.reduce((result,engine)=>{const key=tone(engine.state);result[key]=(result[key]||0)+1;return result;},{});
  $("#decision-state").textContent=fmt(status.system_status||payload.status);
  $("#decision-state").className=`state-badge ${tone(status.system_status||payload.status)}`;
  $("#selected-token-summary").className="selected-token system-summary";
  $("#selected-token-summary").innerHTML=`<div><span class="system-glyph" aria-hidden="true">◎</span><div><h3>RUN ENGINE TOPOLOGY</h3><code>${esc(payload.run_id||status.run_id||selectedRun||"N/A")}</code><small>Persisted dependency graph · selected-run scope</small></div></div>`+
    `<div class="system-summary-stats">${key("engines",engines.length)}${key("available",counts.good||0)}${key("partial / degraded",counts.warn||0)}${key("missing / failed",counts.bad||0)}</div>`;
  const graph=$("#decision-pipeline");
  graph.classList.remove("orbit-canvas","why-layout");
  graph.classList.add("system-orbit");
  graph.classList.toggle("is-live",runIsLive()&&Boolean(latestActivity?.events?.length));
  $("#decision-pipeline").innerHTML=`<svg class="system-orbit-svg" viewBox="0 0 1000 620" role="img" aria-label="Observed engine topology for ${esc(payload.run_id||selectedRun||"selected run")}"><defs><marker id="system-arrow" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="5" markerHeight="5" orient="auto-start-reverse"><path d="M 0 0 L 10 5 L 0 10 z"></path></marker></defs><g class="system-links">${edgeSvg}</g>${nodeSvg}<g class="system-center" transform="translate(500 310)"><circle r="74"></circle><circle r="56"></circle><text text-anchor="middle" y="-5">M3M3</text><text text-anchor="middle" y="15">${esc(status.run_status||selectedRunStatus)}</text></g></svg>`;
  $("#decision-trace").innerHTML=engines.map((engine)=>`<div class="trace-row"><strong>${esc(engine.name)}</strong><span class="${tone(engine.state)}">${esc(engine.state)}</span><small>← ${esc((engine.dependencies||[]).join(", ")||"source")}</small><small>${esc(shortTime(engine.last_activity_at))}</small></div>`).join("")||'<div class="empty-state">No engine evidence for this run.</div>';
  $("#decision-reasons").innerHTML='<span>EDGES: PERSISTED ENGINE DEPENDENCIES</span><span>READ-ONLY DIAGNOSTIC</span>';
  $("#decision-provenance").textContent=JSON.stringify({run_id:payload.run_id,status:payload.status,engine_count:engines.length,dependency_count:edges.length},null,2);
}

function renderDecisionSurface(){
  if(selectedDecisionMode==="system") return renderSystemOrbit();
  if(selectedDetail) return renderTokenOrbit(selectedDetail);
}

function renderDecisionCore(detail){
  selectedDetail=detail;
  renderDecisionSurface();
}

async function selectToken(tokenId){
  selectedTokenId=tokenId;
  if(selectedDecisionMode!=="token") setDecisionMode("token");
  $$("[data-token]").forEach((element)=>element.setAttribute("aria-selected",decodeURIComponent(element.dataset.token)===tokenId));
  const runId=selectedRun;
  try{
    const detail=await api(runPath(`/api/v1/tokens/${encodeURIComponent(tokenId)}`,runId));
    if(runId!==selectedRun||tokenId!==selectedTokenId) return;
    renderDecisionCore(detail);
  }catch(error){
    if(runId===selectedRun) showError(`Token detail unavailable: ${error.message}`);
  }
}

function renderActivity(payload){
  latestActivity=payload;
  if(!$("#activity-filters").children.length){
    $("#activity-filters").innerHTML=(payload.filters||[]).map((filter)=>
      `<button type="button" data-filter="${esc(filter)}" class="${filter===activityFilter?"active":""}">${esc(filter)}</button>`).join("");
    $$("[data-filter]").forEach((button)=>button.addEventListener("click",()=>{
      activityFilter=button.dataset.filter; $$("[data-filter]").forEach((item)=>item.classList.toggle("active",item===button)); renderActivity(latestActivity);
    }));
  }
  const visible=(payload.events||[]).filter((event)=>activityFilter==="ALL"||event.category===activityFilter).slice(0,MAX_ACTIVITY_DOM);
  $("#activity-count").textContent=fmt(visible.length);
  const nextIds=new Set((payload.events||[]).map((event)=>event.event_id));
  $("#activity-stream").innerHTML=visible.map((event)=>{
    const isNew=hasRenderedActivity&&!previousEventIds.has(event.event_id);
    const reasons=(event.reason_codes||[]).slice(0,2).join(" · ");
    const icons={DISCOVERY:"⌕",EVIDENCE:"◇",PROVIDER:"◉",DECISION:"◆",RISK:"△",OUTCOME:"↗",SYSTEM:"◎",ERROR:"!"};
    return `<li class="activity-event event-${esc(String(event.category).toLowerCase())} ${isNew?"new-event":""}">`+
      `<span class="event-icon ${tone(event.status)}" aria-hidden="true">${esc(icons[event.category]||"·")}</span><div class="event-body">`+
      `<div class="event-title"><strong>${esc(event.type)}</strong>${event.status?`<span class="state-badge ${tone(event.status)}">${esc(event.status)}</span>`:""}</div>`+
      `<div class="event-context"><span>${esc(event.component||event.source||"system")}</span><time datetime="${esc(event.timestamp)}">${esc(shortTime(event.timestamp))}</time></div>`+
      `<small>${event.token?`${esc(String(event.token).slice(0,6))}…${esc(String(event.token).slice(-4))} · `:""}${esc(reasons||event.source||"durable event")}</small>`+
      `<code title="${esc(event.event_id)}">${esc(event.event_id)}</code></div></li>`;
  }).join("")||'<li class="empty-state">No durable events for this filter.</li>';
  previousEventIds=nextIds;
  hasRenderedActivity=true;
  renderLiveWire(payload);
  if(selectedDecisionMode==="system") renderSystemOrbit();
}

function sparkPath(values,width=320,height=92,padding=8){
  const numeric=values.filter(Number.isFinite);
  if(!numeric.length) return "";
  const max=Math.max(1,...numeric); const step=(width-padding*2)/Math.max(1,values.length-1); let drawing=false;
  return values.map((value,index)=>{
    if(!Number.isFinite(value)){drawing=false;return "";}
    const command=drawing?"L":"M"; drawing=true;
    return `${command}${(padding+index*step).toFixed(1)},${(height-padding-(value/max)*(height-padding*2)).toFixed(1)}`;
  }).join(" ");
}

function distributionDonut(distribution){
  const entries=Object.entries(distribution).filter(([,value])=>Number.isFinite(Number(value))&&Number(value)>0);
  const total=entries.reduce((sum,[,value])=>sum+Number(value),0);
  if(!total) return '<span class="empty-state">No distribution</span>';
  let offset=25;
  const rings=entries.map(([name,value],index)=>{const share=Number(value)/total*100;const ring=`<circle class="donut-segment segment-${index%6}" cx="21" cy="21" r="15.915" pathLength="100" stroke-dasharray="${share.toFixed(3)} ${(100-share).toFixed(3)}" stroke-dashoffset="${offset.toFixed(3)}"><title>${esc(name)} ${esc(fmt(value))}</title></circle>`;offset-=share;return ring;}).join("");
  return `<svg viewBox="0 0 42 42" role="img" aria-label="Decision distribution, ${esc(fmt(total))} total"><circle class="donut-track" cx="21" cy="21" r="15.915"></circle>${rings}<text x="21" y="20" text-anchor="middle">${esc(fmt(total))}</text><text class="donut-caption" x="21" y="25" text-anchor="middle">TOTAL</text></svg>`;
}

function renderAnalytics(payload,outcomes){
  $("#analytics-window").textContent=`${fmt(payload.rates?.window_seconds)}s window`;
  const series=payload.series||[];
  const throughputSignature=JSON.stringify(series.map((item)=>[item.evidence,item.decisions]));
  const throughputChanged=$("#throughput-chart").dataset.signature!==throughputSignature;
  $("#throughput-chart").dataset.signature=throughputSignature;
  $("#throughput-chart").classList.remove("draw-in"); if(throughputChanged){$("#throughput-chart").getBoundingClientRect();$("#throughput-chart").classList.add("draw-in");}
  $("#throughput-chart").innerHTML=`<path class="spark-grid" d="M8 84H312 M8 46H312 M8 8H312"></path>`+
    `<path class="spark-evidence" pathLength="1" d="${sparkPath(series.map((item)=>numberValue(item.evidence)))}"></path>`+
    `<path class="spark-decisions" pathLength="1" d="${sparkPath(series.map((item)=>numberValue(item.decisions)))}"></path>`+
    series.map((item,index)=>numberValue(item.evidence)!==null?`<circle class="spark-point" cx="${(8+index*(304/Math.max(1,series.length-1))).toFixed(1)}" cy="${(84-(numberValue(item.evidence)/Math.max(1,...series.map((row)=>numberValue(row.evidence)??0)))*76).toFixed(1)}" r="1.4"><title>${esc(item.timestamp)} · ${esc(fmt(item.evidence))} evidence</title></circle>`:"").join("");
  const decision=payload.distributions?.decision||{}; const total=Object.values(decision).reduce((sum,value)=>sum+Number(value),0)||1;
  $("#decision-donut").innerHTML=distributionDonut(decision);
  // Legend colours follow the donut's segment order (positive counts only).
  const segments=Object.entries(decision).filter(([,value])=>Number.isFinite(Number(value))&&Number(value)>0).map(([name])=>name);
  $("#decision-distribution").innerHTML=Object.entries(decision).map(([name,value])=>{
    const segment=segments.indexOf(name);
    return `<div class="bar-item"><span><i class="legend-dot ${segment<0?"":`segment-dot-${segment%6}`}"></i>${esc(name)}</span><strong>${esc(fmt(value))}</strong><em>${esc(pct(Number(value)/total))}</em></div>`;
  }).join("")||'<div class="empty-state">No decisions</div>';
  $("#coverage-chart").innerHTML=Object.entries(payload.coverage||{}).map(([name,value])=>
    `<div class="coverage-item ${tone(Object.keys(value.counts||{})[0])}" role="listitem"><span>${esc(name)}</span>${value.coverage_ratio===null||value.coverage_ratio===undefined?'<strong>N/A</strong>':`<meter min="0" max="1" value="${esc(Number(value.coverage_ratio))}" aria-label="${esc(name)} coverage"></meter><strong>${esc(pct(value.coverage_ratio))}</strong>`}<small>${esc(Object.entries(value.counts||{}).map(([state,count])=>`${state} ${count}`).join(" · ")||"status unavailable")}</small></div>`).join("")||'<div class="empty-state">No evidence coverage</div>';
  $("#outcome-summary").innerHTML=Object.entries(outcomes.horizons||{}).map(([horizon,value])=>{
    if(value.chains){
      return Object.entries(value.chains).map(([chain,result])=>
        `<div class="bar-item horizon-item"><span>${esc(horizon)}s · ${esc(chain)}</span>`+
        `<span>${esc(Object.entries(result.counts||{}).map(([state,count])=>`${state} ${count}`).join(" · ")||result.status)}</span>`+
        `<strong>${esc(result.coverage_ratio==null?result.status:pct(result.coverage_ratio))}</strong></div>`).join("");
    }
    const ratio=value.coverage_ratio;
    return `<div class="bar-item horizon-item"><span>${esc(horizon)}s</span>${ratio===null||ratio===undefined?'<span class="bar-unavailable">N/A</span>':`<meter min="0" max="1" value="${esc(Number(ratio))}" aria-label="${esc(horizon)} second outcome coverage"></meter>`}<strong>${esc(pct(ratio))}</strong></div>`;
  }).join("")||'<div class="empty-state">No outcomes</div>';
}

const admissionPageSize=20;
let admissionPage={runId:null,offset:0};

function campaignTable(headings,rows){
  if(!rows.length) return "";
  const cells=(tag,values)=>values.map((value)=>`<${tag}>${esc(fmt(value))}</${tag}>`).join("");
  return `<table><thead><tr>${cells("th",headings)}</tr></thead><tbody>${rows.map((row)=>
    `<tr>${cells("td",row)}</tr>`).join("")}</tbody></table>`;
}

function reasonCounts(counts,digits=0){
  return Object.entries(counts||{}).map(([reason,count])=>`${reason} ${fmt(count,digits)}`).join(" · ")||"—";
}

function marketStateLabel(state){
  if(state==="launch_curve") return "Launch curve";
  if(state==="dex") return "DEX";
  if(state==="unknown") return "Unknown";
  return state;
}

function liquidityCoverage(report){
  if(!report) return "";
  if(report.status!=="COMPLETE") return "<p>Liquidity diagnostics unavailable.</p>";
  const outcomes=[],followUp=[],allUncertain=[],scenarios=[];
  for(const row of report.rows){
    const key=[row.chain,row.cohort,row.horizon_minutes];
    for(const [state,group] of Object.entries(row.liquidity_by_universe)){
      const cells=[...key,marketStateLabel(state)];
      const changed=group.original_losses_to_unknown;
      outcomes.push([...cells,group.matured,group.priced_exits,group.missing_price,group.funded_alternative,
        group.uncertain.points,group.verified_losses,group.independent_verification]);
      followUp.push([...cells,group.original_losses,changed.points,changed.with_valid_entry,
        changed.later_contradicting_evidence,changed.later_follow_up_without_contradiction,
        changed.insufficient_follow_up,changed.truncated]);
      const all=group.uncertain;
      allUncertain.push([...cells,all.points,all.with_valid_entry,all.later_contradicting_evidence,
        all.later_follow_up_without_contradiction,all.insufficient_follow_up,all.truncated]);
    }
    scenarios.push([...key,row.uncertain_with_valid_entry_total_loss_scenario.points,
      row.assumed_total_loss_conservative_scenario.points,row.assumed_total_loss_conservative_scenario.with_captured_entry]);
  }
  const headings=["Chain","Cohort","Min","Universe"];
  return "<h4>Liquidity at close</h4>"+
    campaignTable([...headings,"Matured","Priced","Missing price","Funded alternative","Uncertain","Verified losses","Verification"],outcomes)+
    "<h4>Original losses reclassified as unknown</h4>"+
    `<p>Follow-up covers ${esc(fmt(report.follow_up_seconds/60))} minutes after expiry. Truncation can overlap any category. Later evidence cannot establish earlier reserves.</p>`+
    campaignTable([...headings,"Original losses","Now unknown","Valid entry","Contradiction","Followed without contradiction","Insufficient follow-up","Truncated"],followUp)+
    "<h4>All uncertain exits, including previously unresolved points</h4>"+
    campaignTable([...headings,"Uncertain","Valid entry","Contradiction","Followed without contradiction","Insufficient follow-up","Truncated"],allUncertain)+
    "<h4>Hypothetical −100% scenarios</h4><p>These are disjoint assumptions. Neither counts as an observed loss.</p>"+
    campaignTable(["Chain","Cohort","Min","All uncertain with valid entry","Other unresolved exits","Other with valid entry"],scenarios);
}

async function loadAdmissionPage(runId,offset){
  admissionPage={runId,offset};
  const requested=admissionPage;
  const newer=$("#admissions-newer"), older=$("#admissions-older");
  newer.disabled=true; older.disabled=true;
  const query=new URLSearchParams({limit:admissionPageSize,offset});
  const marketState=$("#admissions-state").value;
  if(marketState) query.set("state",marketState);
  const payload=await api(runPath(`/api/v1/admissions?${query}`,runId)).catch(()=>null);
  if(admissionPage!==requested||selectedRun!==runId) return;
  const admissions=payload?.admissions||[];
  const rows=admissions.map((row)=>[
    [row.symbol,row.token].filter(Boolean).join(" "),row.chain,
    marketStateLabel(row.market_state),row.venue,money(row.fdv_usd),row.fdv_basis,row.fdv_supply_observed_at_utc,
    money(row.market_cap_usd),row.market_cap_basis,row.pool_age_seconds,
    money(row.main_pool_liquidity_usd),row.pool_address,row.source_observed_at,
  ]);
  const table=campaignTable(["Token","Chain","Market state","Venue at admission","FDV","FDV basis","Supply observed (UTC)",
    "Market cap","Market cap basis","Pool age (s)","Liquidity","Pool","Observed at (UTC)"],rows);
  const state=payload?.status;
  const message=state==="PARTIAL"?"Some admission stores are unavailable."
    :state!=="AVAILABLE"?"Admission data unavailable.":!rows.length?"No admissions on this page.":"";
  $("#campaign-admissions").innerHTML=(message?`<p>${esc(message)}</p>`:"")+table;
  newer.disabled=offset===0; older.disabled=!payload?.has_more;
}

$("#admissions-newer").addEventListener("click",()=>loadAdmissionPage(selectedRun,Math.max(0,admissionPage.offset-admissionPageSize)));
$("#admissions-older").addEventListener("click",()=>loadAdmissionPage(selectedRun,admissionPage.offset+admissionPageSize));
$("#admissions-state").addEventListener("change",()=>loadAdmissionPage(selectedRun,0));

function renderSolanaAdmissionSummary(summary){
  const rows=(summary?.hours||[]).map((hour)=>[
    hour.hour,hour.start_utc,hour.end_utc,hour.complete?"Complete":"Partial",hour.unique_tokens,
    hour.by_state?.launch_curve,hour.by_state?.dex,hour.by_state?.unknown,
  ]);
  $("#campaign-solana-admissions").innerHTML=summary?.status==="AVAILABLE"
    ?`<p>First Solana admissions · Average per complete campaign hour ${esc(fmt(summary.average_unique_tokens_per_full_hour,2))}</p>`+
      campaignTable(["Campaign hour","Start (UTC)","End (UTC)","Window","Unique tokens","Launch curve","DEX","Unknown"],rows)
    :"<p>Hourly Solana admissions unavailable.</p>";
}

async function renderCampaignEvidence(status,runId,sequence){
  const panel=$("#provenance-campaign");
  const lifecycle=status.campaign_lifecycle;
  panel.classList.toggle("hidden",!lifecycle);
  if(!lifecycle) return;
  $("#campaign-lifecycle").textContent=[lifecycle.state,lifecycle.classification,
    lifecycle.finalization_status&&`Finalization ${lifecycle.finalization_status}`].filter(Boolean).join(" · ");
  renderSolanaAdmissionSummary(status.solana_admissions);
  if(admissionPage.runId!==runId){
    for(const id of ["admissions","register","reference","cycle"]) $(`#campaign-${id}`).textContent="";
  }
  const [register,reference,profile]=await Promise.all([
    ...["candidate-register","outcome-reference","cycle-profile"].map((name)=>
      api(runPath(`/api/v1/${name}`,runId)).catch(()=>null)),
    loadAdmissionPage(runId,admissionPage.runId===runId?admissionPage.offset:0),
  ]);
  if(sequence!==loadSequence||selectedRun!==runId) return;
  const funnel=(period,chains)=>Object.entries(chains||{}).map(([chain,row])=>{
    const unique=row.unique_tokens;
    return [period,chain,row.discovered,unique?.discovered,row.candidates,unique?.candidates,row.admitted,unique?.admitted,
      unique&&reasonCounts(unique.admitted_by_state),reasonCounts(row.discarded_by_reason),
      unique&&reasonCounts(unique.discarded_by_primary_reason)];
  });
  const registerRows=[...funnel("Total",register?.chains),
    ...Object.entries(register?.hours||{}).flatMap(([hour,chains])=>funnel(hour,chains))];
  $("#campaign-register").innerHTML=`<p>${esc(register?.status||"UNAVAILABLE")} · Recorded dropped writes ${esc(fmt(register?.dropped_writes))}</p>`+
    (campaignTable(["Hour (UTC)","Chain","Discovery events","Discovered tokens","Candidate events","Candidate tokens",
      "Admission events","Admitted tokens","Admitted tokens by state","Discard events by reason",
      "Discarded tokens by first primary reason"],registerRows)
      ||"<p>Candidate counts unavailable.</p>");
  const referenceRows=Object.entries(reference?.horizons||{}).flatMap(([seconds,cohorts])=>
    Object.entries(cohorts).map(([cohort,row])=>[Number(seconds)/60,cohort,row.eligible,row.evaluable,reasonCounts(row.missing_by_cause)]));
  const coverage=referenceRows.length
    ?`<p>Solana · As of ${esc(fmt(reference.as_of_utc))}</p>`+
      campaignTable(["Horizon (min)","Cohort","Eligible","Evaluable","Missing by cause"],referenceRows)
    :"<p>Reference outcome coverage unavailable.</p>";
  const sample=reference?.discard_sample;
  const strata=(sample?.strata||[]).map((row)=>[
    marketStateLabel(row.market_state),row.age_band,row.fdv_band,row.reason_class,row.seen,row.drawn,row.sampled,
    row.excluded,fmt(row.inclusion_probability,6),fmt(row.inverse_probability_weight,2),
  ]);
  $("#campaign-reference").innerHTML=coverage+liquidityCoverage(reference?.liquidity_diagnostics)+(sample
    ?"<h4>Discard sample strata</h4>"+(campaignTable(["Market state","Age band","FDV band","Reason class","Seen","Drawn",
      "Sampled","Excluded","Inclusion probability","IPW weight"],strata)||
      (sample.status==="AVAILABLE"?"<p>No stored draws.</p>":"<p>Discard sample strata unavailable.</p>"))
    :"");
  const profileRows=["cycle","checkpoint"].flatMap((kind)=>{
    const row=profile?.[kind];
    return row?[[kind,row.t1,row.outcome,fmt(row.mono_s,3),reasonCounts(row.stages,3)]]:[];
  });
  $("#campaign-cycle").innerHTML=campaignTable(["Latest","Ended at (UTC)","Status","Duration (s)","Stage times (s)"],profileRows)
    ||"<p>Cycle profile unavailable.</p>";
}

function heatBand(ratio){
  // Bands, not a fake continuum: none, low, partial, full coverage.
  if(ratio<=0) return 0;
  if(ratio<0.34) return 1;
  if(ratio<1) return 2;
  return 3;
}

function renderCoverage(payload){
  const buckets=payload.buckets||[]; const components=payload.components||[];
  if(!buckets.length||!components.length){
    $("#coverage-heatmap").innerHTML='<div class="empty-state">No final feature evidence for this run yet.</div>';
    $("#coverage-window").textContent="component evidence coverage over time";
    return;
  }
  $("#coverage-window").textContent=`${fmt(payload.bucket_seconds)}s buckets · ${fmt(buckets.length)} windows · (available+partial)/total`;
  const left=62; const top=4; const cell=Math.max(6,Math.min(22,Math.floor(560/buckets.length))); const rowHeight=12;
  const width=left+buckets.length*cell+4; const height=top+components.length*rowHeight+14;
  const cells=components.map((component,row)=>{
    const y=top+row*rowHeight;
    const label=`<text class="heat-label" x="${left-5}" y="${y+9}" text-anchor="end">${esc(component)}</text>`;
    return label+buckets.map((bucket,column)=>{
      const value=bucket.components?.[component]; const x=left+column*cell;
      if(!value) return `<rect class="heat-cell heat-empty" x="${x}" y="${y}" width="${cell}" height="${rowHeight}"><title>${esc(component)} · ${esc(bucket.start_utc)} · no evidence</title></rect>`;
      const ratio=Number(value.coverage_ratio);
      return `<rect class="heat-cell heat-${heatBand(ratio)}" x="${x}" y="${y}" width="${cell}" height="${rowHeight}"><title>${esc(component)} · ${esc(bucket.start_utc)} · ${esc(pct(ratio))} of ${esc(fmt(value.total))}</title></rect>`;
    }).join("");
  }).join("");
  const first=shortTime(buckets[0].start_utc); const last=shortTime(buckets[buckets.length-1].start_utc);
  const times=`<text class="heat-time" x="${left}" y="${height-2}">${esc(first)}</text><text class="heat-time" x="${width-4}" y="${height-2}" text-anchor="end">${esc(last)}</text>`;
  // The scan line marks "now being read"; it carries no value of its own.
  const scan=runIsLive()&&!motionOff()
    ? `<rect class="heat-scan" x="${left}" y="${top}" width="${cell}" height="${components.length*rowHeight}"><animate attributeName="x" from="${left}" to="${left+(buckets.length-1)*cell}" dur="${Math.max(4,buckets.length*0.35).toFixed(1)}s" repeatCount="indefinite"></animate></rect>` : "";
  $("#coverage-heatmap").innerHTML=`<svg width="${width*1.6}" height="${height*1.6}" viewBox="0 0 ${width} ${height}" preserveAspectRatio="xMinYMin meet">${cells}${scan}${times}</svg>`+
    '<div class="heat-legend"><span><i class="heat-empty"></i>no evidence</span><span><i class="heat-0"></i>0%</span><span><i class="heat-1"></i>&lt;34%</span><span><i class="heat-2"></i>partial</span><span><i class="heat-3"></i>100%</span></div>';
}

function renderEngines(payload){
  latestEngines=payload;
  $("#engine-map").innerHTML=(payload.engines||[]).map((engine)=>
    `<article class="engine ${tone(engine.state)}" data-engine="${esc(engine.engine_id)}"><span class="engine-index" aria-hidden="true">${esc(String((payload.engines||[]).indexOf(engine)+1).padStart(2,"0"))}</span>`+
    `<strong>${esc(engine.name)}</strong><small class="${tone(engine.state)}">● ${esc(engine.state)}</small>`+
    `<small>count ${esc(fmtCount(engine.count))} · ${esc(shortTime(engine.last_activity_at))}${engine.latency_seconds!==null&&engine.latency_seconds!==undefined?` · ${esc(fmt(engine.latency_seconds,3))}s`:""}</small><small>input ← ${esc((engine.dependencies||[]).join(", ")||"source")}</small></article>`).join("")||'<div class="empty-state">No engine evidence.</div>';
  const migration=payload.migration_evidence||{};
  $("#cme-state").textContent=migration.message||`${fmt(migration.status)} · ${fmtCount(migration.count)} events`;
  $("#cme-state").className=`cme-state ${tone(migration.status)}`;
  if(selectedDecisionMode==="system") renderSystemOrbit();
}

function renderReadiness(payload){
  $("#blockers").innerHTML=(payload.blockers||[]).map((blocker)=>`<span>${esc(blocker)}</span>`).join("")||'<span>NO PERSISTED BLOCKERS</span>';
}

function showError(message){ $("#error").textContent=message; $("#error").classList.remove("hidden"); setConnection("ERROR","READ MODEL OFFLINE"); }
function clearError(){ $("#error").classList.add("hidden"); setConnection("ONLINE","SYSTEM ONLINE"); }

function scheduleDataRefresh(){
  if(dataTimer) clearInterval(dataTimer);
  dataTimer=null; nextRefreshAt=null;
  if(selectedRunStatus === "LIVE"){
    nextRefreshAt=Date.now()+LIVE_REFRESH_MS;
    dataTimer=setInterval(()=>{nextRefreshAt=Date.now()+LIVE_REFRESH_MS;loadRun(selectedRun);},LIVE_REFRESH_MS);
  }
}

function renderRuns(index){
  const known=new Map(index.runs.map((run)=>[run.run_id,run]));
  if(selectedRun&&!known.has(selectedRun)) userSelectedRun=false;
  if(!selectedRun||!known.has(selectedRun)||(!userSelectedRun&&selectedRun!==index.selected_run_id)) selectedRun=index.selected_run_id;
  const selected=known.get(selectedRun); selectedRunStatus=selected?.status||"UNKNOWN";
  $("#run-selector").innerHTML=index.runs.map((run)=>`<option value="${esc(run.run_id)}" ${run.run_id===selectedRun?"selected":""}>${esc(run.status)} · ${esc(run.run_id)} · ${esc(readableTime(run.last_activity_at))}</option>`).join("");
  $("#run-selector").disabled=!index.runs.length;
  $("#selected-run").textContent=selected?`${selected.status} · READ-ONLY · ${selected.run_id}`:"NO RUNS · READ-ONLY";
  $("#selected-run").className=tone(selectedRunStatus);
  if(!selected) renderPriceWatch(null);
  document.body.classList.toggle("run-live",runIsLive());
}

async function loadRun(runId){
  if(!runId) return;
  if(pendingRunLoads.has(runId)) return pendingRunLoads.get(runId);
  const request=readRun(runId).finally(()=>pendingRunLoads.delete(runId));
  pendingRunLoads.set(runId,request);
  return request;
}

const pendingRunLoads=new Map();
const pendingTokenLoads=new Map();
const TOKEN_SORT_KEY="m3m3-token-sort-v1";
let tokenSortDirection="desc";
let tokenSearchTimer;

function tokenFeedPath(chain,decision,limit=50,{sort,direction,search}={}){
  const query=new URLSearchParams({limit});
  if(chain&&chain!=="ALL") query.set("chain",chain);
  if(decision&&decision!=="ALL") query.set("decision",decision);
  if(sort){ query.set("sort",sort); query.set("direction",direction); }
  if(search) query.set("q",search);
  return `/api/v1/tokens?${query}`;
}

function selectedTokenFeedPath(){
  return tokenFeedPath($("#chain-filter").value,$("#decision-filter").value,50,{
    sort:$("#token-sort").value,direction:tokenSortDirection,search:$("#token-search").value.trim(),
  });
}

function paintTokenSort(){
  const button=$("#token-sort-direction");
  button.disabled=!$("#token-sort").value;
  button.textContent=tokenSortDirection==="asc"?"↑ Ascending":"↓ Descending";
}

function restoreTokenSort(){
  const select=$("#token-sort");
  try{
    const stored=JSON.parse(localStorage.getItem(TOKEN_SORT_KEY));
    if([...select.options].some((option)=>option.value===stored?.sort)) select.value=stored.sort;
    if(stored?.direction==="asc") tokenSortDirection="asc";
  }catch(_error){ /* the page uses the default sort */ }
  paintTokenSort();
}

function changeTokenSort(){
  paintTokenSort();
  try{
    localStorage.setItem(TOKEN_SORT_KEY,JSON.stringify({sort:$("#token-sort").value,direction:tokenSortDirection}));
  }catch(_error){ /* sort stays for this page only */ }
  refreshTokenFeed();
}

function refreshTokenFeed(){
  const runId=selectedRun;
  if(runId) loadTokens(runId).catch((error)=>{
    if(runId===selectedRun) showError(`Token feed unavailable: ${error.message}`);
  });
}

function loadTokens(runId){
  if(!pendingTokenLoads.has(runId)){
    const request=(async()=>{
      while(runId===selectedRun){
        const path=selectedTokenFeedPath();
        const tokens=await api(runPath(path,runId));
        if(runId!==selectedRun) return;
        if(path===selectedTokenFeedPath()){
          renderTokens(tokens);
          return;
        }
      }
    })().finally(()=>pendingTokenLoads.delete(runId));
    pendingTokenLoads.set(runId,request);
  }
  return pendingTokenLoads.get(runId);
}

async function readRun(runId){
  const sequence=++loadSequence;
  try{
    const results=await Promise.allSettled([
      api(runPath("/api/v1/status",runId)),
      api(runPath("/api/v1/providers",runId)),api(runPath("/api/v1/readiness",runId)),
      api(runPath("/api/v1/outcomes",runId)),api(runPath("/api/v1/activity?limit=200",runId)),
      api(runPath("/api/v1/analytics",runId)),api(runPath("/api/v1/engines",runId)),
      api(runPath("/api/v1/coverage",runId)),loadTokens(runId),
    ]);
    if(sequence!==loadSequence||runId!==selectedRun) return;
    const [status,providers,readiness,outcomes,activity,analytics,engines,coverage]=results.map((result)=>{
      if(result.status==="rejected") throw result.reason;
      return result.value;
    });
    renderStatus(status,analytics,readiness); renderProviders(providers,analytics);
    renderActivity(activity); renderAnalytics(analytics,outcomes); renderEngines(engines); renderReadiness(readiness); renderCoverage(coverage);
    clearError();
    await renderCampaignEvidence(status,runId,sequence);
  }catch(error){ if(sequence===loadSequence) showError(`Read model unavailable: ${error.message}`); }
}

async function refreshRunIndex(){
  try{
    const previous=selectedRun; const index=await api("/api/v1/runs"); renderRuns(index);
    if(selectedRun&&selectedRun!==previous){
      selectedTokenId=null; selectedDetail=null; latestEngines=null; latestStatus=null; hasRenderedActivity=false;
      populateTokenFilters(null);
      renderPriceWatch(null);
      previousTokenState=new Map(); previousEventIds=new Set(); previousPipelineState=new Map();
      await loadRun(selectedRun);
    }
    scheduleDataRefresh();
  }catch(error){ showError(`Run index unavailable: ${error.message}`); }
}

function setMobileView(view){
  $$("[data-view]").forEach((button)=>button.setAttribute("aria-pressed",button.dataset.view===view));
  $$("[data-mobile-panel]").forEach((panel)=>panel.classList.toggle("mobile-visible",panel.dataset.mobilePanel===view));
}

function setCoreView(view){
  $$("[data-core-view]").forEach((button)=>button.setAttribute("aria-selected",button.dataset.coreView===view));
  $$("[data-core-panel]").forEach((panel)=>panel.classList.toggle("hidden",panel.dataset.corePanel!==view));
}

function setDecisionMode(mode){
  selectedDecisionMode=mode;
  $$("[data-decision-mode]").forEach((button)=>button.setAttribute("aria-pressed",button.dataset.decisionMode===mode));
  renderDecisionSurface();
}

function applyTheme(choice){
  const resolved=choice==="system"?(matchMedia("(prefers-color-scheme: light)").matches?"light":"dark"):choice;
  document.documentElement.dataset.theme=resolved;
  $$("[data-theme-choice]").forEach((button)=>button.setAttribute("aria-pressed",button.dataset.themeChoice===choice));
  try{ localStorage.setItem("m3m3-theme",choice); }catch(_error){ /* theme stays for this page only */ }
  refreshNucleusPalette();
}

function storedTheme(){
  try{ return localStorage.getItem("m3m3-theme")||"dark"; }catch(_error){ return "dark"; }
}

async function init(){
  $("#decision-core-mark").innerHTML=nucleusIcon("nucleus");
  $("#price-watch-icon").innerHTML=nucleusIcon("priceWatch");
  applyTheme(storedTheme()); applyPrefs(); applyLayout(); restoreTokenSort();
  setMobileView("live"); showPage(pageFromHash());
  await refreshRunIndex(); setInterval(refreshRunIndex,RUN_INDEX_REFRESH_MS);
}

$("#run-selector").addEventListener("change",async(event)=>{
  userSelectedRun=true; selectedRun=event.target.value; selectedTokenId=null;
  selectedDetail=null; latestEngines=null; latestStatus=null; hasRenderedActivity=false;
  populateTokenFilters(null);
  renderPriceWatch(null);
  previousTokenState=new Map(); previousEventIds=new Set(); previousPipelineState=new Map();
  const index=await api("/api/v1/runs"); renderRuns(index); scheduleDataRefresh(); await loadRun(selectedRun);
});
$("#token-search").addEventListener("input",()=>{
  clearTimeout(tokenSearchTimer);
  tokenSearchTimer=setTimeout(refreshTokenFeed,250);
});
for(const filter of ["#chain-filter","#decision-filter"]){
  $(filter).addEventListener("change",refreshTokenFeed);
}
$("#token-sort").addEventListener("change",changeTokenSort);
$("#token-sort-direction").addEventListener("click",()=>{
  tokenSortDirection=tokenSortDirection==="asc"?"desc":"asc";
  changeTokenSort();
});
$$("[data-view]").forEach((button)=>button.addEventListener("click",()=>setMobileView(button.dataset.view)));
$$("[data-core-view]").forEach((button)=>button.addEventListener("click",()=>setCoreView(button.dataset.coreView)));
$$("[data-decision-mode]").forEach((button)=>button.addEventListener("click",()=>setDecisionMode(button.dataset.decisionMode)));
$$("[data-theme-choice]").forEach((button)=>button.addEventListener("click",()=>applyTheme(button.dataset.themeChoice)));
matchMedia("(prefers-color-scheme: light)").addEventListener("change",()=>{
  if(storedTheme()==="system") applyTheme("system");
});
setInterval(()=>{
  $("#clock").textContent=new Date().toISOString().replace("T"," ").slice(0,19)+"Z";
  $("#refresh-countdown").textContent=nextRefreshAt?`next poll ${Math.max(0,Math.ceil((nextRefreshAt-Date.now())/1000))}s`:`${selectedRunStatus} · no live polling`;
},1000);
// ---- Pages -----------------------------------------------------------------
const PAGES=["overview","logs","settings"];
let currentPage="overview";

function pageFromHash(){
  const hash=location.hash.replace("#","");
  if(hash==="logs"||hash==="settings"||hash==="boards") return hash;
  if(hash.startsWith("settings-")) return "settings";
  return "overview";
}

function showPage(page){
  currentPage=page;
  $$("main > [data-page]").forEach((section)=>section.classList.toggle("hidden",section.dataset.page!==page));
  $$(".primary-nav a").forEach((link)=>link.classList.toggle("active",
    page==="overview" ? link.getAttribute("href")==="#overview" : link.dataset.pageLink===page));
  window.scrollTo(0,0);
  if(page==="logs") startLogs(); else stopLogs();
  if(page==="settings"){
    loadSettings();
    syncSettingsSection();
    if(!admission.draft) loadAdmissionProfiles();
  }
  if(page==="boards") startBoards(); else stopBoards();
}

// ---- Preferences (this browser only) ------------------------------------------
// Motion defaults on: remote desktop sessions report reduced motion although the
// operator wants the live view; "Follow OS" restores the OS preference.
const PREF_DEFAULTS={density:"comfortable",scale:"md",motion:"on",font:"mono"};

function readPref(name){
  try{ return localStorage.getItem(`m3m3-${name}`)||PREF_DEFAULTS[name]; }catch(_error){ return PREF_DEFAULTS[name]; }
}

function applyPrefs(){
  const root=document.documentElement;
  root.dataset.density=readPref("density"); root.dataset.scale=readPref("scale"); root.dataset.font=readPref("font");
  $$("[data-pref-select]").forEach((select)=>{select.value=readPref(select.dataset.prefSelect);});
  const motion=readPref("motion");
  root.dataset.motion=motion==="off"||(motion==="system"&&reducedMotion.matches) ? "off" : "on";
  $$("[data-pref]").forEach((group)=>$$(`[data-pref="${group.dataset.pref}"] button`).forEach((button)=>
    button.setAttribute("aria-pressed",button.dataset.value===readPref(group.dataset.pref))));
  syncNucleus();
}

function setPref(name,value){
  try{ localStorage.setItem(`m3m3-${name}`,value); }catch(_error){ /* preference stays for this page only */ }
  applyPrefs();
}

// ---- Logs --------------------------------------------------------------------
const LOG_POLL_MS=2000;
const LOG_BUFFER=2000;
const logState={timer:null,services:[],selected:null,cursors:new Map(),lines:[],pending:[],paused:false,follow:true,run:null,busy:false};

function logLevel(line){
  // Counters such as "errors=0" or "DEGRADED=12" are not events.
  if(/\b(ERROR|CRITICAL)\b(?!=)|Traceback|database is locked|cycle_errors=[1-9]|[^_]errors=[1-9]|"code":"[A-Z_]*(FAIL|ERROR)/.test(line)) return "ERROR";
  if(/\b(WARN|WARNING|RATE_LIMITED)\b(?!=)|"code":"/.test(line)) return "WARN";
  return "INFO";
}

function logLineVisible(entry){
  const query=$("#log-filter").value.trim().toLowerCase(); const level=$("#log-level").value;
  return (level==="ALL"||entry.level===level)&&(!query||entry.text.toLowerCase().includes(query));
}

function logLineHtml(entry){
  return `<li class="log-line level-${entry.level.toLowerCase()}"><span class="log-service-tag">${esc(entry.service)}</span><code>${esc(entry.text)}</code></li>`;
}

function paintLogs(){
  const visible=logState.lines.filter(logLineVisible);
  $("#log-console").innerHTML=visible.slice(-800).map(logLineHtml).join("")||'<li class="empty-state">No lines for this filter yet.</li>';
  if(logState.follow&&!logState.paused) $("#log-console").scrollTop=$("#log-console").scrollHeight;
  updateLogChrome();
}

function appendLogEntries(entries){
  if(!entries.length) return;
  if(logState.paused){ logState.pending.push(...entries); updateLogChrome(); return; }
  logState.lines.push(...entries);
  if(logState.lines.length>LOG_BUFFER) logState.lines.splice(0,logState.lines.length-LOG_BUFFER);
  const consoleElement=$("#log-console");
  if(consoleElement.querySelector(".empty-state")) return paintLogs();
  consoleElement.insertAdjacentHTML("beforeend",entries.filter(logLineVisible).map(logLineHtml).join(""));
  while(consoleElement.children.length>800) consoleElement.firstElementChild.remove();
  if(logState.follow) consoleElement.scrollTop=consoleElement.scrollHeight;
  updateLogChrome();
}

function updateLogChrome(){
  const pause=$("#log-pause");
  pause.setAttribute("aria-pressed",String(logState.paused));
  pause.textContent=logState.paused?"▶ Resume":"❚❚ Pause";
  $("#log-follow").setAttribute("aria-pressed",String(logState.follow));
  const banner=$("#log-paused-banner");
  banner.classList.toggle("hidden",!logState.paused);
  banner.textContent=logState.paused?`PAUSED · ${logState.pending.length} new line${logState.pending.length===1?"":"s"} waiting · press Resume or Space`:"";
  $("#log-stats").textContent=`${logState.lines.length} lines in view buffer · polling every ${LOG_POLL_MS/1000}s${selectedRunStatus==="LIVE"?"":" · run not LIVE, files may be final"}`;
}

function renderLogServices(){
  const items=[{name:"__all__",label:"All services"},...logState.services.map((service)=>({name:service.name,label:service.name,service}))];
  $("#log-service-list").innerHTML=items.map((item)=>{
    const service=item.service; const active=item.name===logState.selected;
    const meta=service?`${fmt(Math.round(service.size/1024))} KB · ${shortTime(new Date(service.modified_ns/1e6).toISOString())}`:`${logState.services.length} services`;
    return `<button type="button" role="tab" class="log-service" aria-selected="${active}" data-log-service="${esc(item.name)}"><i aria-hidden="true"></i><span><b>${esc(item.label)}</b><small>${esc(meta)}</small></span></button>`;
  }).join("")||'<div class="empty-state">No log files for this run.</div>';
  $$("[data-log-service]").forEach((button)=>button.addEventListener("click",()=>selectLogService(button.dataset.logService)));
  const service=logState.services.find((item)=>item.name===logState.selected);
  $("#log-service-name").textContent=logState.selected==="__all__"?"ALL SERVICES":(logState.selected||"NO SERVICE").toUpperCase();
  $("#log-service-path").textContent=service?service.path:"merged in arrival order";
}

function selectLogService(name){
  logState.selected=name; logState.lines=[]; logState.pending=[]; logState.cursors=new Map();
  renderLogServices(); paintLogs(); pollLogs();
}

async function pollLogs(){
  if(logState.busy||!selectedRun) return;
  logState.busy=true;
  try{
    if(logState.run!==selectedRun){
      logState.run=selectedRun; logState.selected=null; logState.lines=[]; logState.pending=[]; logState.cursors=new Map();
      $("#logs-run").textContent=selectedRun; $("#log-console").innerHTML="";
    }
    const listing=await api(runPath("/api/v1/logs"));
    logState.services=listing.services||[];
    if(!logState.selected) logState.selected=logState.services.length?"__all__":null;
    renderLogServices();
    const targets=logState.selected==="__all__"?logState.services.map((item)=>item.name):(logState.selected?[logState.selected]:[]);
    const chunks=await Promise.all(targets.map(async(name)=>{
      const cursor=logState.cursors.get(name);
      const chunk=await api(runPath(`/api/v1/logs?service=${encodeURIComponent(name)}${cursor===undefined?"":`&cursor=${cursor}`}`));
      logState.cursors.set(name,chunk.cursor);
      return (chunk.lines||[]).map((text)=>({service:name,text,level:logLevel(text)}));
    }));
    appendLogEntries(chunks.flat());
  }catch(error){
    $("#log-stats").textContent=`Log stream unavailable: ${error.message}`;
  }finally{ logState.busy=false; }
}

function startLogs(){
  if(logState.timer) return;
  pollLogs(); logState.timer=setInterval(pollLogs,LOG_POLL_MS);
}

function stopLogs(){ clearInterval(logState.timer); logState.timer=null; }

function toggleLogPause(){
  logState.paused=!logState.paused;
  if(!logState.paused&&logState.pending.length){
    logState.lines.push(...logState.pending); logState.pending=[];
    if(logState.lines.length>LOG_BUFFER) logState.lines.splice(0,logState.lines.length-LOG_BUFFER);
    return paintLogs();
  }
  updateLogChrome();
}

// ---- Settings ----------------------------------------------------------------
let latestSettings=null;
let latestProviders=null;
const COINGECKO_DEMO_PROVIDER="coingecko-demo";

function settingsMessage(text,toneName="good"){
  const element=$("#settings-message");
  element.className=`settings-message ${toneName}`; element.textContent=text;
  clearTimeout(element._timer); element._timer=setTimeout(()=>element.classList.add("hidden"),7000);
}

async function postSettings(body){
  if(!latestSettings?.write_enabled) return settingsMessage("Settings are read-only on this bind (LAN). Start the dashboard on 127.0.0.1 to edit.","bad");
  const response=await fetch("/api/v1/settings",{method:"POST",headers:{"Content-Type":"application/json","X-M3M3-Settings-Token":latestSettings.write_token},body:JSON.stringify(body)});
  const payload=await response.json();
  if(!response.ok){ settingsMessage(payload.message||payload.error||`HTTP ${response.status}`,"bad"); return false; }
  latestSettings=payload; renderSettings(); return true;
}

function campaignField(field){
  const id=`setting-${field.name}`;
  const input=field.kind==="choice"
    ? `<select id="${id}" name="${esc(field.name)}">${field.choices.map((choice)=>`<option value="${esc(choice)}" ${choice===field.value?"selected":""}>${esc(choice)}</option>`).join("")}</select>`
    : `<input id="${id}" name="${esc(field.name)}" type="number" inputmode="decimal" min="${esc(field.minimum)}" max="${esc(field.maximum)}" step="${field.kind==="int"?1:"any"}" value="${esc(field.value)}">`;
  return `<label class="campaign-field" for="${id}"><span>${esc(field.label)}</span>${input}<small>${esc(field.unit)} · default ${esc(fmt(field.default,2))} · ${field.source==="local_settings"?"<b>custom</b>":"built-in"}</small></label>`;
}

function providerRows(){
  const health=new Map((latestProviders?.providers||[]).map((provider)=>[String(provider.provider_name).toLowerCase(),provider]));
  const field=(name)=>(latestSettings?.campaign||[]).find((item)=>item.name===name);
  const rows=[
    ["Solana RPC","solana_rpc","rpc_max_requests_per_minute"],
    ["GMGN","gmgn","gmgn_max_requests_per_minute"],
    ["CoinGecko Demo",COINGECKO_DEMO_PROVIDER,null],
  ];
  if(!latestStatus?.chain_scope||latestStatus.chain_scope.includes("robinhood")){
    rows.push(["Robinhood RPC","robinhood_rpc",null]);
  }
  return `<table class="settings-table"><thead><tr><th>Provider</th><th>Status (selected run)</th><th>Success</th><th>Latency p50</th><th>Budget (next campaign)</th></tr></thead><tbody>${rows.map(([label,key,budget])=>{
    const provider=health.get(key)??[...health.entries()].find(([name])=>name.includes(key.split("_")[0]))?.[1];
    const ratio=provider?successRatio(provider):null; const budgetField=budget?field(budget):null;
    const budgetLabel=budgetField
      ? `${esc(fmt(budgetField.value))} ${esc(budgetField.unit)} <a href="#settings-campaign" class="inline-link">edit</a>`
      : key===COINGECKO_DEMO_PROVIDER
        ? 'Pending validation · <a href="#settings-secrets" class="inline-link">API key settings</a>'
        : "not budgeted";
    return `<tr><td><b>${esc(label)}</b></td><td><span class="state-badge ${tone(provider?.status)}">${esc(provider?.status||"NO DATA")}</span></td>`+
      `<td>${ratio===null?"N/A":esc(pct(ratio))}</td><td>${provider?.latency_p50_seconds!=null?`${esc(fmt(provider.latency_p50_seconds*1000,0))} ms`:"N/A"}</td>`+
      `<td>${budgetLabel}</td></tr>`;
  }).join("")}</tbody></table>`+
  (field("gmgn_mode")?`<p class="muted">GMGN enrichment mode for the next campaign: <b>${esc(field("gmgn_mode").value)}</b> · GMGN is optional, read-only enrichment.</p>`:"");
}

function secretRows(){
  return `<table class="settings-table"><thead><tr><th>Credential</th><th>Status</th><th>Source</th><th>Set new value</th><th></th></tr></thead><tbody>${(latestSettings?.secrets||[]).map((secret)=>
    `<tr><td><b>${esc(secret.label)}</b><small>${esc(secret.name)}</small></td>`+
    `<td><span class="state-badge ${secret.configured?"good":"bad"}">${secret.configured?"CONFIGURED":"MISSING"}</span></td>`+
    `<td>${esc(secret.source==="process_environment"?"process environment":secret.source==="env_file"?".env (repo root)":"—")}${secret.env_file_overridden?'<small class="warn">.env value overridden by process environment</small>':""}</td>`+
    `<td><input type="password" autocomplete="off" spellcheck="false" data-secret-input="${esc(secret.name)}" placeholder="${secret.kind==="url"?"https://…":"paste new value"}" aria-label="New value for ${esc(secret.label)}"></td>`+
    `<td class="secret-actions"><button type="button" class="log-button" data-secret-save="${esc(secret.name)}">Save</button><button type="button" class="log-button" data-secret-clear="${esc(secret.name)}">Clear .env</button></td></tr>`).join("")}</tbody></table>`+
    '<p class="muted">Values are written to the repository-root .env (git-ignored) and are never sent back to the browser. A value set in the process environment takes priority at campaign start.</p>';
}

function renderSettings(){
  const settings=latestSettings; if(!settings) return;
  $("#settings-provider-table").innerHTML=providerRows();
  $("#settings-secret-table").innerHTML=secretRows();
  $("#settings-campaign-form").innerHTML=(settings.campaign||[]).map(campaignField).join("");
  $("#settings-save-campaign").disabled=!settings.write_enabled;
  const configuredSecrets=(settings.secrets||[]).filter((secret)=>secret.configured).length;
  const custom=(settings.campaign||[]).filter((field)=>field.source==="local_settings").length;
  $("#settings-status-summary").textContent=settings.write_enabled?"Editable on this machine":"Read-only (LAN bind)";
  $("#settings-status").innerHTML=[
    ["Appearance","this browser","good"],
    ["Providers",`${(latestProviders?.providers||[]).length} reporting in run`,"good"],
    ["Secrets",`${configuredSecrets} / ${(settings.secrets||[]).length} configured`,configuredSecrets===(settings.secrets||[]).length?"good":"warn"],
    ["Campaign defaults",`${custom} custom · next start`,custom?"warn":"good"],
    ["AI models","not available","neutral"],["Notifications","not available","neutral"],
    ["Execution","locked","bad"],
  ].map(([label,value,toneName])=>`<div class="status-row"><i class="${toneName}" aria-hidden="true"></i><span>${esc(label)}</span><strong class="${toneName}">${esc(value)}</strong></div>`).join("")+
    (settings.settings_error?`<p class="bad">${esc(settings.settings_error)}</p>`:"");
  renderSettingsAudit();
  $$("[data-secret-save]").forEach((button)=>button.addEventListener("click",async()=>{
    const input=$(`[data-secret-input="${button.dataset.secretSave}"]`);
    if(!input.value.trim()) return settingsMessage("Type a value first.","warn");
    const saved=await postSettings({secrets:{[button.dataset.secretSave]:input.value}});
    input.value="";
    if(saved) settingsMessage(`${button.dataset.secretSave} saved to .env.`);
  }));
  $$("[data-secret-clear]").forEach((button)=>button.addEventListener("click",async()=>{
    if(!confirm(`Remove ${button.dataset.secretClear} from the repository .env?`)) return;
    if(await postSettings({secrets:{[button.dataset.secretClear]:null}})) settingsMessage(`${button.dataset.secretClear} removed from .env.`);
  }));
}

function renderSettingsAudit(){
  const labels={secret:"Updated credentials",campaign:"Updated campaign defaults",
    admission_profile:"Saved admission profile",admission_selection:"Saved offline selection"};
  const changes=[...(latestSettings?.recent_changes||[]),...(admission.catalog?.recent_changes||[])];
  changes.sort((a,b)=>String(b.at_utc).localeCompare(String(a.at_utc)));
  $("#settings-audit").innerHTML=changes.slice(0,20).map((change)=>
    `<li><time>${esc(readableTime(change.at_utc))}</time><b>${esc(labels[change.kind]||"Updated settings")}</b><small>${esc((change.fields||[]).join(", "))}</small></li>`).join("")||'<li class="muted">No local changes recorded yet.</li>';
}

async function loadSettings(){
  try{
    const [settings,providers]=await Promise.all([api("/api/v1/settings"),selectedRun?api(runPath("/api/v1/providers")).catch(()=>null):null]);
    latestSettings=settings; latestProviders=providers; renderSettings();
  }catch(error){ settingsMessage(`Settings unavailable: ${error.message}`,"bad"); }
}

async function saveCampaignSettings(){
  const changes={};
  (latestSettings?.campaign||[]).forEach((field)=>{
    const element=$(`#setting-${field.name}`); if(!element) return;
    const value=field.kind==="choice"?element.value:Number(element.value);
    if(String(value)!==String(field.value)) changes[field.name]=value;
  });
  if(!Object.keys(changes).length) return settingsMessage("Nothing changed.","warn");
  if(await postSettings({campaign:changes})) settingsMessage(`Saved ${Object.keys(changes).length} campaign default(s). They apply at the next campaign start.`);
}

function syncSettingsSection(){
  const hash=location.hash.startsWith("#settings-")?location.hash:"#settings-general";
  $$("#settings-sections a").forEach((link)=>{
    const active=link.hash===hash;
    link.classList.toggle("active",active);
    if(active) link.setAttribute("aria-current","location"); else link.removeAttribute("aria-current");
  });
  document.getElementById(hash.slice(1))?.scrollIntoView();
}

// ---- Offline admission profiles --------------------------------------------
const ADMISSION_PATH="/api/v1/admission-profiles";
const ADMISSION_CHAINS={solana:"Solana",robinhood:"Robinhood"};
const admission={catalog:null,version:null,draft:null,busy:false,unavailable:false};

function admissionFeedback(selector,text="",toneName="good"){
  const element=$(selector);
  element.textContent=text;
  element.className=text?`settings-message ${toneName}`:"settings-message hidden";
}

function renderAdmissionControls(){
  const {catalog,version,draft,busy,unavailable}=admission;
  const profiles=catalog?.profiles||[];
  const name=version?.profile.name;
  const versions=profiles.find((profile)=>profile.name===name)?.versions||[];
  const writable=catalog?.write_enabled&&!unavailable;
  const canStart=writable&&!busy&&!draft;
  $("#admission-retry").classList.toggle("hidden",!unavailable);
  $("#admission-name").innerHTML=profiles.map((profile)=>
    `<option value="${esc(profile.name)}" ${profile.name===name?"selected":""}>${esc(profile.name)}</option>`).join("")||"<option>No profiles available</option>";
  $("#admission-version").innerHTML=versions.map((row,index)=>
    `<option value="${esc(row.digest)}" ${row.digest===version?.digest?"selected":""}>v${esc(row.version)}${index===0?" (latest)":""}</option>`).join("")||"<option>No saved version</option>";
  $("#admission-name").disabled=busy||Boolean(draft)||!profiles.length;
  $("#admission-version").disabled=busy||Boolean(draft)||!versions.length;
  $("#admission-new").disabled=!canStart;
  $("#admission-edit").disabled=!canStart||!version||versions[0]?.digest!==version.digest;
  $("#admission-clone").disabled=!canStart||!version;
  $("#admission-fields").disabled=!draft||busy;
  $("#admission-save").disabled=!draft||busy||!writable;
  $("#admission-cancel").disabled=busy;
  $("#admission-version-info").classList.toggle("hidden",!version||Boolean(draft));
  if(version){
    const date=version.created_at_utc?readableTime(version.created_at_utc):"Starter version";
    $("#admission-identity").textContent=`${name} v${version.profile.version} · ${date} · SHA-256 ${version.digest}`;
    $("#admission-export").href=`${ADMISSION_PATH}?export=${encodeURIComponent(version.digest)}`;
  }
  $("#admission-form").classList.toggle("hidden",!version&&!draft);
  $("#admission-draft-actions").classList.toggle("hidden",!draft);
  for(const [chain,label] of Object.entries(ADMISSION_CHAINS)){
    const selection=catalog?.selections[chain];
    const selectedText=selection?`${selection.name} v${selection.version} · ${selection.digest}`:"None saved";
    $(`#admission-selected-${chain}`).textContent=unavailable?"Unavailable":catalog?selectedText:"Loading…";
    const action=$(`[data-admission-select="${chain}"]`);
    action.disabled=!canStart||!version||selection?.digest===version.digest;
    action.textContent=selection&&selection.digest===version?.digest?`Saved for ${label}`:`Use for ${label}`;
  }
}

function admissionRuleHtml(rule,editable){
  const options=(values,selected)=>values.map((value)=>
    `<option ${value===selected?"selected":""}>${esc(value)}</option>`).join("");
  return `<div class="admission-rule" data-admission-rule role="group">
    <label class="campaign-field"><span>Field</span><select data-rule-value="field">${options(admission.catalog.fields,rule.field)}</select></label>
    <label class="admission-enable"><input type="checkbox" data-rule-value="enabled" ${rule.enabled?"checked":""}> Enabled</label>
    <label class="campaign-field"><span>Minimum</span><input type="number" min="0" step="any" data-rule-value="min" value="${esc(rule.min)}"></label>
    <label class="campaign-field"><span>Maximum</span><input type="number" min="0" step="any" data-rule-value="max" value="${esc(rule.max)}"></label>
    <label class="campaign-field"><span>Missing policy</span><select data-rule-value="missing_policy">${options(admission.catalog.missing_policies,rule.missing_policy)}</select></label>
    <label class="campaign-field"><span>Pending TTL (s)</span><input type="number" min="0" step="1" data-rule-value="pending_ttl_seconds" value="${esc(rule.pending_ttl_seconds)}"></label>
    ${editable?'<button type="button" class="log-button" data-admission-remove>Remove rule</button>':""}
  </div>`;
}

function updateAdmissionChain(section){
  const count=section.querySelector("[data-admission-count]");
  if(!count) return;
  const rules=[...section.querySelectorAll("[data-admission-rule]")];
  const label=ADMISSION_CHAINS[section.dataset.admissionChain];
  rules.forEach((row,index)=>row.setAttribute("aria-label",`${label} rule ${index+1}`));
  const enabled=rules.filter((row)=>row.querySelector("[data-rule-value=enabled]").checked).length;
  count.textContent=enabled?`${enabled} enabled ${enabled===1?"rule":"rules"}`:"No enabled rules";
  const add=section.querySelector("[data-admission-add]");
  if(add) add.disabled=rules.length>=admission.catalog.fields.length;
}

function admissionStateRulesHtml(stateRules){
  return [["launch_curve","Launch curve"],["dex","DEX"]].map(([state,label])=>{
    const rows=stateRules[state].map((rule)=>[
      rule.field,rule.enabled?"Yes":"No",rule.min,rule.max,rule.missing_policy,rule.pending_ttl_seconds,
    ]);
    return `<h4>${label} rules (read-only)</h4>${campaignTable(
      ["Field","Enabled","Minimum","Maximum","Missing policy","Pending TTL (s)"],rows
    )||"<p>No rules</p>"}`;
  }).join("");
}

function renderAdmissionEditor(){
  const {draft,version}=admission;
  const profile=version?.profile;
  const chains=draft?.operation==="new"?null:profile?.chains;
  const headings={new:"New profile",clone:`Clone ${profile?.name} v${profile?.version}`,edit:`Edit ${profile?.name} v${profile?.version}`};
  $("#admission-editor-heading").textContent=headings[draft?.operation]||"Saved rules";
  const namedDraft=draft&&draft.operation!=="edit";
  $("#admission-draft-name-field").classList.toggle("hidden",!namedDraft);
  $("#admission-draft-name").disabled=!namedDraft;
  $("#admission-draft-name").value="";
  $("#admission-chains").innerHTML=draft||profile?Object.entries(ADMISSION_CHAINS).map(([chain,label])=>{
    const config=chains?.[chain];
    return `<fieldset class="admission-chain" data-admission-chain="${chain}">
      <legend>${label}</legend>
      <div class="admission-chain-header">
        <label class="campaign-field"><span>Maximum data age (s)</span><input type="number" min="0" step="1" data-admission-stale value="${esc(config?.stale_max_age_seconds??0)}"></label>
        ${chain==="solana"?`<label class="campaign-field"><span>Launch curves</span>
          <select data-admission-curve ${draft&&!config?.state_rules?"":"disabled"}>
            <option value="" ${!config?.launch_curve_policy?"selected":""}>Exclude (default)</option>
            <option value="exclude" ${config?.launch_curve_policy==="exclude"?"selected":""}>Exclude</option>
            <option value="include" ${config?.launch_curve_policy==="include"?"selected":""}>Include</option>
          </select></label>`:""}
        ${config?.state_rules?"":'<span class="admission-note" data-admission-count></span>'}
        ${draft&&!config?.state_rules?'<button type="button" class="log-button" data-admission-add>Add rule</button>':""}
      </div>
      ${config?.state_rules?admissionStateRulesHtml(config.state_rules):
        `<div class="admission-rules">${(config?.filters||[]).map((rule)=>admissionRuleHtml(rule,Boolean(draft))).join("")}</div>`}
    </fieldset>`;
  }).join(""):"";
  $$("[data-admission-chain]").forEach(updateAdmissionChain);
  admissionFeedback("#admission-form-error");
}

async function loadAdmissionCatalog(){
  admission.catalog=await api(ADMISSION_PATH);
  admission.unavailable=false;
  renderSettingsAudit();
}

async function loadAdmissionVersion(digest){
  admission.version=digest?await api(`${ADMISSION_PATH}?digest=${encodeURIComponent(digest)}`):null;
  renderAdmissionEditor();
}

async function loadAdmissionProfiles(){
  if(admission.busy||admission.draft) return;
  admission.busy=true;
  renderAdmissionControls();
  try{
    await loadAdmissionCatalog();
    await loadAdmissionVersion(admission.version?.digest||admission.catalog.profiles[0]?.versions[0]?.digest);
    admissionFeedback("#admission-message",admission.catalog.write_enabled?"":"Read-only on this dashboard bind. Saved versions can still be exported.","warn");
  }catch(error){
    admission.unavailable=true;
    admissionFeedback("#admission-message",`Admission profiles unavailable. ${error.message}`,"bad");
  }finally{
    admission.busy=false;
    renderAdmissionControls();
  }
}

async function browseAdmissionVersion(digest,control){
  const focused=document.activeElement===control;
  admission.busy=true;
  renderAdmissionControls();
  try{
    await loadAdmissionVersion(digest);
  }catch(error){ admissionFeedback("#admission-message",`Version unavailable. ${error.message}`,"bad"); }
  finally{
    admission.busy=false;
    renderAdmissionControls();
    if(focused) control.focus();
  }
}

function readAdmissionNumber(input){
  const value=input.value===""?null:Number(input.value);
  if(input.validity.badInput||input.validity.rangeUnderflow||input.validity.stepMismatch||
      (value!==null&&!Number.isFinite(value))){
    input.focus();
    throw new Error(`Check the number for ${input.parentElement.querySelector("span").textContent.toLowerCase()}.`);
  }
  return value;
}

function readAdmissionChains(){
  return Object.fromEntries($$("[data-admission-chain]").map((section)=>{
    const chain=section.dataset.admissionChain;
    const stateRules=admission.draft?.operation==="new"?null:admission.version?.profile.chains[chain]?.state_rules;
    const filters=[...section.querySelectorAll("[data-admission-rule]")].map((rule)=>{
      const get=(field)=>rule.querySelector(`[data-rule-value="${field}"]`);
      const row={field:get("field").value,enabled:get("enabled").checked,min:readAdmissionNumber(get("min")),
        max:readAdmissionNumber(get("max")),missing_policy:get("missing_policy").value};
      const ttl=readAdmissionNumber(get("pending_ttl_seconds"));
      if(ttl!==null) row.pending_ttl_seconds=ttl;
      return row;
    });
    const policy=section.querySelector("[data-admission-curve]")?.value;
    return [chain,{filters,stale_max_age_seconds:readAdmissionNumber(section.querySelector("[data-admission-stale]")),
      ...(policy?{launch_curve_policy:policy}:{}),...(stateRules?{state_rules:stateRules}:{})}];
  }));
}

function beginAdmissionDraft(operation){
  admission.draft={operation};
  admissionFeedback("#admission-message");
  renderAdmissionEditor();
  admission.draft.original=JSON.stringify(readAdmissionChains());
  renderAdmissionControls();
  if(operation==="edit") $("[data-admission-stale]").focus(); else $("#admission-draft-name").focus();
}

async function postAdmission(body){
  const token=await writeToken();
  const response=await fetch(ADMISSION_PATH,{method:"POST",headers:{"Content-Type":"application/json","X-M3M3-Settings-Token":token||""},body:JSON.stringify(body)});
  const payload=await response.json();
  if(!response.ok){
    if(response.status===409) await loadAdmissionCatalog().catch(()=>{});
    throw new Error(payload.message||payload.error||`HTTP ${response.status}`);
  }
  admission.catalog=payload;
  renderSettingsAudit();
  return payload;
}

async function saveAdmissionVersion(event){
  event.preventDefault();
  if(!admission.draft||admission.busy) return;
  const focusBeforeSave=document.activeElement;
  const {operation,original}=admission.draft;
  admissionFeedback("#admission-form-error");
  try{
    const body={operation};
    if(operation!=="edit"){
      const name=$("#admission-draft-name");
      body.name=name.value.trim();
      if(!body.name){ name.focus(); throw new Error("Enter a new profile name."); }
    }
    if(operation!=="new") body.base_digest=admission.version.digest;
    const chains=readAdmissionChains();
    if(operation==="new"||JSON.stringify(chains)!==original) body.chains=chains;
    admission.busy=true;
    renderAdmissionControls();
    const {saved}=await postAdmission(body);
    admission.draft=null;
    admission.version=saved;
    renderAdmissionEditor();
    admissionFeedback("#admission-message",`Saved ${saved.profile.name} v${saved.profile.version}.`);
  }catch(error){ admissionFeedback("#admission-form-error",error.message,"bad"); }
  finally{
    admission.busy=false;
    renderAdmissionControls();
    if(!admission.draft) $("#admission-version").focus();
    else if(document.activeElement===document.body) focusBeforeSave.focus();
  }
}

async function selectAdmissionVersion(chain){
  if(!admission.version||admission.draft||admission.busy) return;
  const button=$(`[data-admission-select="${chain}"]`);
  const focused=document.activeElement===button;
  admission.busy=true;
  renderAdmissionControls();
  try{
    const expected_revision=admission.catalog.selections[chain]?.revision||0;
    await postAdmission({operation:"select",chain,digest:admission.version.digest,expected_revision});
    admissionFeedback("#admission-message",`Saved ${admission.version.profile.name} v${admission.version.profile.version} for ${ADMISSION_CHAINS[chain]} offline analysis.`);
  }catch(error){ admissionFeedback("#admission-message",error.message,"bad"); }
  finally{
    admission.busy=false;
    renderAdmissionControls();
    if(focused&&document.activeElement===document.body) (button.disabled?$("#admission-version"):button).focus();
  }
}

$("#admission-name").addEventListener("change",(event)=>{
  const profile=admission.catalog.profiles.find((row)=>row.name===event.target.value);
  if(profile) browseAdmissionVersion(profile.versions[0].digest,event.target);
});
$("#admission-version").addEventListener("change",(event)=>browseAdmissionVersion(event.target.value,event.target));
$("#admission-retry").addEventListener("click",loadAdmissionProfiles);
for(const operation of ["new","edit","clone"]){
  $(`#admission-${operation}`).addEventListener("click",()=>beginAdmissionDraft(operation));
}
$("#admission-form").addEventListener("submit",saveAdmissionVersion);
$("#admission-cancel").addEventListener("click",()=>{
  const operation=admission.draft.operation;
  admission.draft=null;
  renderAdmissionEditor();
  renderAdmissionControls();
  const trigger=$(`#admission-${operation}`);
  (trigger.disabled?$("#admission-version"):trigger).focus();
});
$("#admission-chains").addEventListener("click",(event)=>{
  const button=event.target.closest("[data-admission-add],[data-admission-remove]");
  if(!button) return;
  const section=button.closest("[data-admission-chain]");
  if(button.hasAttribute("data-admission-add")){
    const used=new Set([...section.querySelectorAll("[data-rule-value=field]")].map((input)=>input.value));
    const field=admission.catalog.fields.find((candidate)=>!used.has(candidate));
    if(!field) return;
    const rules=section.querySelector(".admission-rules");
    rules.insertAdjacentHTML("beforeend",admissionRuleHtml({field,enabled:false,missing_policy:"pass"},true));
    rules.lastElementChild.querySelector("[data-rule-value=field]").focus();
  }else{
    button.closest("[data-admission-rule]").remove();
  }
  updateAdmissionChain(section);
  if(button.hasAttribute("data-admission-remove")) section.querySelector("[data-admission-add]").focus();
});
$("#admission-chains").addEventListener("change",(event)=>{
  if(event.target.matches("[data-rule-value=enabled]")) updateAdmissionChain(event.target.closest("[data-admission-chain]"));
});
$$("[data-admission-select]").forEach((button)=>button.addEventListener("click",()=>selectAdmissionVersion(button.dataset.admissionSelect)));

$$("[data-pref-select]").forEach((select)=>select.addEventListener("change",()=>setPref(select.dataset.prefSelect,select.value)));
$$("[data-pref] button").forEach((button)=>button.addEventListener("click",()=>setPref(button.closest("[data-pref]").dataset.pref,button.dataset.value)));
$("#log-pause").addEventListener("click",toggleLogPause);
$("#log-follow").addEventListener("click",()=>{logState.follow=!logState.follow;paintLogs();});
$("#log-clear").addEventListener("click",()=>{logState.lines=[];logState.pending=[];paintLogs();});
$("#log-filter").addEventListener("input",paintLogs);
$("#log-level").addEventListener("change",paintLogs);
$("#log-console").addEventListener("scroll",()=>{
  const element=$("#log-console");
  const atBottom=element.scrollHeight-element.scrollTop-element.clientHeight<24;
  if(!atBottom&&logState.follow){logState.follow=false;updateLogChrome();}
});
document.addEventListener("keydown",(event)=>{
  if(currentPage!=="logs"||event.target.closest("input,select,textarea,button")) return;
  if(event.code==="Space"){event.preventDefault();toggleLogPause();}
  if(event.code==="End"){logState.follow=true;paintLogs();}
});
$("#settings-save-campaign").addEventListener("click",saveCampaignSettings);
reducedMotion.addEventListener("change",applyPrefs);
window.addEventListener("hashchange",()=>{
  const page=pageFromHash();
  if(page!==currentPage) showPage(page);
  else if(page==="settings") syncSettingsSection();
});
// ---- Customizable overview layout (this browser only) --------------------------
// Widgets only rearrange existing panels; they never add data of their own.
const LAYOUT_KEY="m3m3-layout-v1";
const LAYOUT_COLUMNS=12;
const LAYOUT_DEFAULTS={
  order:["pulse","feed","decision","activity","analytics","providers","engine","integrity","capability"],
  span:{pulse:12,feed:3,decision:6,activity:3,analytics:9,providers:3,engine:7,integrity:5,capability:12},
};
let layoutEditing=false;

function readLayout(){
  let stored={};
  try{ stored=JSON.parse(localStorage.getItem(LAYOUT_KEY)||"{}")||{}; }catch(_error){ stored={}; }
  const known=new Set(LAYOUT_DEFAULTS.order);
  const order=(Array.isArray(stored.order)?stored.order:[]).filter((id)=>known.has(id));
  LAYOUT_DEFAULTS.order.forEach((id)=>{ if(!order.includes(id)) order.push(id); });
  const span={...LAYOUT_DEFAULTS.span}; const height={};
  Object.entries(stored.span||{}).forEach(([id,value])=>{ if(known.has(id)&&Number.isInteger(value)&&value>=2&&value<=LAYOUT_COLUMNS) span[id]=value; });
  Object.entries(stored.height||{}).forEach(([id,value])=>{ if(known.has(id)&&Number.isFinite(value)&&value>=140&&value<=2400) height[id]=Math.round(value); });
  const hidden=(Array.isArray(stored.hidden)?stored.hidden:[]).filter((id)=>known.has(id));
  return {order,span,height,hidden};
}

function saveLayout(layout){
  try{ localStorage.setItem(LAYOUT_KEY,JSON.stringify(layout)); }catch(_error){ /* layout stays for this page only */ }
}

function widgetTitle(element){
  return (element.querySelector(".eyebrow,.section-kicker")?.textContent||element.dataset.widget).replace(/[◫◇≋▤⚠]/g,"").trim();
}

function applyLayout(){
  const layout=readLayout();
  layout.order.forEach((id,index)=>{
    const element=$(`[data-widget="${id}"]`); if(!element) return;
    element.style.order=String(index);
    element.style.setProperty("--widget-span",String(layout.span[id]));
    element.style.setProperty("--widget-height",layout.height[id]?`${layout.height[id]}px`:"");
    element.classList.toggle("widget-hidden",layout.hidden.includes(id));
    element.classList.toggle("widget-sized",Boolean(layout.height[id]));
  });
  $("#layout-tray").innerHTML=layout.hidden.map((id)=>{
    const element=$(`[data-widget="${id}"]`);
    return `<button type="button" class="log-button" data-layout-show="${esc(id)}">+ ${esc(element?widgetTitle(element):id)}</button>`;
  }).join("")||'<span class="layout-hint">All panels visible</span>';
  $$("[data-layout-show]").forEach((button)=>button.addEventListener("click",()=>{
    const next=readLayout(); next.hidden=next.hidden.filter((id)=>id!==button.dataset.layoutShow); saveLayout(next); applyLayout();
  }));
  syncNucleus();
}

function setLayoutEditing(editing){
  layoutEditing=editing;
  $("#page-overview").classList.toggle("layout-editing",editing);
  $("#layout-edit").setAttribute("aria-pressed",String(editing));
  $("#layout-edit").textContent=editing?"✓ Done":"✎ Customize layout";
  ["#layout-hint","#layout-tray","#layout-reset"].forEach((selector)=>$(selector).classList.toggle("hidden",!editing));
  $$("[data-widget]").forEach((element)=>{
    element.querySelector(":scope > .widget-chrome")?.remove();
    element.querySelector(":scope > .widget-resize")?.remove();
    element.draggable=false;
    if(!editing) return;
    element.insertAdjacentHTML("afterbegin",`<div class="widget-chrome"><span class="widget-grip" aria-hidden="true">⠿</span><b>${esc(widgetTitle(element))}</b><button type="button" class="widget-hide" aria-label="Hide ${esc(widgetTitle(element))}">✕</button></div>`);
    element.insertAdjacentHTML("beforeend",'<span class="widget-resize" aria-hidden="true"></span>');
    const chrome=element.querySelector(":scope > .widget-chrome");
    chrome.addEventListener("pointerdown",()=>{ element.draggable=true; });
    chrome.querySelector(".widget-hide").addEventListener("click",()=>{
      const next=readLayout(); if(!next.hidden.includes(element.dataset.widget)) next.hidden.push(element.dataset.widget); saveLayout(next); applyLayout();
    });
    element.querySelector(":scope > .widget-resize").addEventListener("pointerdown",(event)=>startWidgetResize(event,element));
  });
}

function startWidgetResize(event,element){
  event.preventDefault();
  const grid=$("#page-overview"); const gap=parseFloat(getComputedStyle(grid).columnGap)||10;
  const column=(grid.clientWidth-gap*(LAYOUT_COLUMNS-1))/LAYOUT_COLUMNS;
  const rect=element.getBoundingClientRect(); const id=element.dataset.widget;
  let span=readLayout().span[id]; let height=null;
  const move=(moveEvent)=>{
    span=Math.max(2,Math.min(LAYOUT_COLUMNS,Math.round((moveEvent.clientX-rect.left+gap)/(column+gap))));
    height=Math.max(140,Math.min(2400,Math.round((moveEvent.clientY-rect.top)/20)*20));
    element.style.setProperty("--widget-span",String(span));
    element.style.setProperty("--widget-height",`${height}px`); element.classList.add("widget-sized");
  };
  const end=()=>{
    window.removeEventListener("pointermove",move); window.removeEventListener("pointerup",end); window.removeEventListener("pointercancel",end);
    const next=readLayout(); next.span[id]=span; if(height) next.height[id]=height; saveLayout(next); applyLayout();
  };
  window.addEventListener("pointermove",move); window.addEventListener("pointerup",end); window.addEventListener("pointercancel",end);
}

$("#page-overview").addEventListener("dragstart",(event)=>{
  const widget=event.target.closest?.("[data-widget]");
  if(!layoutEditing||!widget){ event.preventDefault(); return; }
  event.dataTransfer.setData("text/plain",widget.dataset.widget); event.dataTransfer.effectAllowed="move";
  widget.classList.add("widget-dragging");
});
$("#page-overview").addEventListener("dragend",(event)=>{
  event.target.closest?.("[data-widget]")?.classList.remove("widget-dragging");
  $$("[data-widget]").forEach((element)=>{element.draggable=false;element.classList.remove("widget-drop-target");});
});
$("#page-overview").addEventListener("dragover",(event)=>{
  const target=event.target.closest?.("[data-widget]");
  if(!layoutEditing||!target) return;
  event.preventDefault();
  $$("[data-widget]").forEach((element)=>element.classList.toggle("widget-drop-target",element===target));
});
$("#page-overview").addEventListener("drop",(event)=>{
  const target=event.target.closest?.("[data-widget]"); const source=event.dataTransfer.getData("text/plain");
  if(!layoutEditing||!target||!source||source===target.dataset.widget) return;
  event.preventDefault();
  const next=readLayout(); const order=next.order.filter((id)=>id!==source);
  const rect=target.getBoundingClientRect(); const after=event.clientX>rect.left+rect.width/2;
  order.splice(order.indexOf(target.dataset.widget)+(after?1:0),0,source);
  next.order=order; saveLayout(next); applyLayout();
});
$("#layout-edit").addEventListener("click",()=>setLayoutEditing(!layoutEditing));
$("#layout-reset").addEventListener("click",()=>{
  try{ localStorage.removeItem(LAYOUT_KEY); }catch(_error){ /* nothing stored */ }
  applyLayout();
});
// ---- Boards: named widget dashboards (stored in config/local) -----------------
// Every widget reads an existing endpoint; none computes or invents a metric.
const BOARD_REFRESH_MS=5000;
const WIDGET_LABELS={kpi:"KPI tile",sparkline:"Sparkline",logs:"Log tail",providers:"Provider health",
  token:"Pinned token",distribution:"Decision distribution",activity:"Activity stream",tokens:"Token list"};
const WIDGET_DEFAULT_SPAN={kpi:3,sparkline:4,logs:6,providers:4,token:4,distribution:4,activity:4,tokens:5};
const KPI_LABELS={candidates_per_minute:"Candidates / min",decisions_per_minute:"Decisions / min",decisions:"Decisions",
  pending:"Pending",failed:"Failed",ledger_status:"Ledger",replay_status:"Replay",readiness_verdict:"Readiness",blocker_count:"Blockers"};
const boardState={doc:null,catalog:{},writable:false,active:null,editing:false,timer:null,logs:new Map(),busy:false};

function boardMessage(text,toneName="good"){
  const element=$("#board-message");
  element.className=`settings-message ${toneName}`; element.textContent=text;
  clearTimeout(element._timer); element._timer=setTimeout(()=>element.classList.add("hidden"),6000);
}

function activeBoard(){ return boardState.doc?.boards.find((board)=>board.id===boardState.active)||null; }

function slug(text,taken){
  const base=String(text).toLowerCase().replace(/[^a-z0-9]+/g,"-").replace(/^-+|-+$/g,"").slice(0,30)||"board";
  let value=base; let index=2;
  while(taken.has(value)) value=`${base}-${index++}`;
  return value;
}

async function writeToken(){
  if(latestSettings?.write_token) return latestSettings.write_token;
  latestSettings=await api("/api/v1/settings");
  return latestSettings.write_token;
}

async function saveBoards(nextDoc){
  if(!boardState.writable){ boardMessage("Boards are read-only on this bind (LAN).","bad"); return false; }
  const response=await fetch("/api/v1/boards",{method:"POST",headers:{"Content-Type":"application/json","X-M3M3-Settings-Token":await writeToken()},body:JSON.stringify({boards:nextDoc.boards})});
  const payload=await response.json();
  if(!response.ok){ boardMessage(payload.message||payload.error||`HTTP ${response.status}`,"bad"); return false; }
  boardState.doc=payload; return true;
}

function starterWidgets(){
  return [
    {id:"w-decisions",type:"kpi",span:3,height:null,config:{metric:"decisions_per_minute"}},
    {id:"w-pending",type:"kpi",span:3,height:null,config:{metric:"pending"}},
    {id:"w-replay",type:"kpi",span:3,height:null,config:{metric:"replay_status"}},
    {id:"w-readiness",type:"kpi",span:3,height:null,config:{metric:"readiness_verdict"}},
    {id:"w-spark",type:"sparkline",span:6,height:null,config:{series:"decisions",points:60}},
    {id:"w-dist",type:"distribution",span:6,height:null,config:{}},
    {id:"w-tokens",type:"tokens",span:6,height:420,config:{chain:"ALL",decision:"ALL",limit:10}},
    {id:"w-logs",type:"logs",span:6,height:420,config:{service:"manager",lines:120,level:"ALL"}},
  ];
}

async function loadBoards(){
  const payload=await api("/api/v1/boards");
  boardState.doc=payload; boardState.catalog=payload.widget_types||{}; boardState.writable=Boolean(payload.write_enabled);
  if(payload.boards_error) boardMessage(payload.boards_error,"bad");
  let stored=null; try{ stored=localStorage.getItem("m3m3-active-board"); }catch(_error){ stored=null; }
  boardState.active=payload.boards.some((board)=>board.id===stored)?stored:payload.boards[0]?.id||null;
  $("#board-widget-type").innerHTML=Object.keys(boardState.catalog).map((type)=>`<option value="${esc(type)}">${esc(WIDGET_LABELS[type]||type)}</option>`).join("");
  renderBoardShell();
}

function renderBoardShell(){
  const boards=boardState.doc?.boards||[];
  $("#board-tabs").innerHTML=boards.map((board)=>`<button type="button" role="tab" aria-selected="${board.id===boardState.active}" data-board-tab="${esc(board.id)}">${esc(board.name)}</button>`).join("")||'<span class="layout-hint">No boards yet · create one with + New board</span>';
  $$("[data-board-tab]").forEach((button)=>button.addEventListener("click",()=>{
    boardState.active=button.dataset.boardTab;
    try{ localStorage.setItem("m3m3-active-board",boardState.active); }catch(_error){ /* active board for this page only */ }
    renderBoardShell();
  }));
  ["#board-edit","#board-export"].forEach((selector)=>{ $(selector).disabled=!activeBoard(); });
  $("#board-edit").setAttribute("aria-pressed",String(boardState.editing));
  $("#board-edit").textContent=boardState.editing?"✓ Done":"✎ Edit board";
  $("#board-edit-tools").classList.toggle("hidden",!boardState.editing);
  $("#board-grid").classList.toggle("board-editing",boardState.editing);
  const board=activeBoard();
  $("#board-grid").innerHTML=board ? board.widgets.map((widget)=>
    `<article class="panel board-widget widget-${esc(widget.type)}" data-board-widget="${esc(widget.id)}" ${widget.height?'data-sized="true"':""}>`+
    `<header class="board-widget-head"><span class="widget-grip" aria-hidden="true">⠿</span><b>${esc(widget.config.title||WIDGET_LABELS[widget.type]||widget.type)}</b><small>${esc(widget.config.run_id||"selected run")}</small>`+
    `<span class="board-widget-tools"><button type="button" data-widget-config="${esc(widget.id)}" aria-label="Configure">⚙</button><button type="button" data-widget-remove="${esc(widget.id)}" aria-label="Remove">✕</button></span></header>`+
    `<div class="board-widget-body"><span class="layout-hint">Loading…</span></div>`+
    `<span class="widget-resize" aria-hidden="true"></span></article>`).join("")||'<div class="empty-state">This board is empty · Edit board → Add widget.</div>'
    : '<div class="empty-state">Create a board to start: + New board.</div>';
  // Sizes go through the CSSOM: the CSP forbids inline style attributes.
  (board?.widgets||[]).forEach((widget)=>{
    const element=$(`[data-board-widget="${CSS.escape(widget.id)}"]`); if(!element) return;
    element.style.setProperty("--widget-span",String(widget.span));
    if(widget.height) element.style.setProperty("--widget-height",`${widget.height}px`);
  });
  $$("[data-widget-config]").forEach((button)=>button.addEventListener("click",()=>openWidgetDialog(button.dataset.widgetConfig)));
  $$("[data-widget-remove]").forEach((button)=>button.addEventListener("click",()=>removeWidget(button.dataset.widgetRemove)));
  $$("[data-board-widget] .widget-resize").forEach((handle)=>handle.addEventListener("pointerdown",(event)=>startBoardResize(event,handle.closest("[data-board-widget]"))));
  $$("[data-board-widget] .board-widget-head").forEach((head)=>head.addEventListener("pointerdown",()=>{ if(boardState.editing) head.closest("[data-board-widget]").draggable=true; }));
  refreshBoardData();
}

const fetchOnce=(cache,path)=>{ if(!cache.has(path)) cache.set(path,api(path).catch((error)=>({__error:error.message}))); return cache.get(path); };

async function refreshBoardData(){
  const board=activeBoard(); if(!board||boardState.busy) return;
  boardState.busy=true; const cache=new Map();
  try{
    await Promise.all(board.widgets.map(async(widget)=>{
      const body=$(`[data-board-widget="${CSS.escape(widget.id)}"] .board-widget-body`); if(!body) return;
      const runId=widget.config.run_id||selectedRun;
      try{ body.innerHTML=await renderWidget(widget,runId,cache); }
      catch(error){ body.innerHTML=`<span class="bad">${esc(error.message)}</span>`; }
      attachLogoFallbacks();
    }));
  }finally{ boardState.busy=false; }
}

async function widgetData(cache,path,runId){
  const payload=await fetchOnce(cache,runPath(path,runId));
  if(payload?.__error) throw new Error(`${path.split("?")[0]} unavailable`);
  return payload;
}

async function renderWidget(widget,runId,cache){
  const config=widget.config;
  if(!runId) return '<span class="layout-hint">No run selected</span>';
  if(widget.type==="kpi"){
    const [status,analytics]=await Promise.all([widgetData(cache,"/api/v1/status",runId),widgetData(cache,"/api/v1/analytics",runId)]);
    const values={candidates_per_minute:fmt(analytics.rates?.candidates_per_minute,2),decisions_per_minute:fmt(analytics.rates?.decisions_per_minute,2),
      decisions:fmtCount(status.counts?.decisions),pending:fmtCount(status.counts?.pending),failed:fmtCount(status.counts?.failed),ledger_status:fmt(status.ledger_status),
      replay_status:fmt(status.replay_status),readiness_verdict:fmt(status.readiness_verdict),blocker_count:fmtCount(status.blocker_count)};
    const value=values[config.metric];
    return `<div class="kpi-tile"><span>${esc(KPI_LABELS[config.metric])}</span><strong class="${/^[\d.,]+$/.test(value)?"":tone(value)}">${esc(value)}</strong><small>${esc(status.run_status||"")} · ${esc(runId)}</small></div>`;
  }
  if(widget.type==="sparkline"){
    const analytics=await widgetData(cache,"/api/v1/analytics",runId);
    const values=(analytics.series||[]).map((item)=>numberValue(item[config.series])).slice(-config.points);
    const numeric=values.filter((value)=>value!==null);
    if(numeric.length<2) return '<span class="layout-hint">Not enough durable points yet</span>';
    return `<div class="spark-widget"><div><span>${esc(config.series)}</span><strong>${esc(fmt(numeric.at(-1),2))}</strong><small>${numeric.length} points · max ${esc(fmt(Math.max(...numeric),2))}</small></div>`+
      `<svg viewBox="0 0 320 92" preserveAspectRatio="none" role="img" aria-label="${esc(config.series)} series"><path class="spark-evidence" d="${sparkPath(values.map((value)=>value??NaN))}"></path></svg></div>`;
  }
  if(widget.type==="logs"){
    const key=`${boardState.active}:${widget.id}:${runId}:${config.service}`;
    const state=boardState.logs.get(key)||{cursor:undefined,lines:[]};
    const chunk=await api(runPath(`/api/v1/logs?service=${encodeURIComponent(config.service)}${state.cursor===undefined?"":`&cursor=${state.cursor}`}`,runId)).catch(()=>null);
    if(!chunk) return `<span class="layout-hint">Service "${esc(config.service)}" has no log in this run</span>`;
    state.cursor=chunk.cursor; state.lines.push(...(chunk.lines||[])); state.lines=state.lines.slice(-500); boardState.logs.set(key,state);
    const lines=state.lines.map((text)=>({text,level:logLevel(text)})).filter((line)=>config.level==="ALL"||line.level===config.level).slice(-config.lines);
    return `<ol class="log-console widget-log">${lines.map((line)=>`<li class="log-line level-${line.level.toLowerCase()}"><code>${esc(line.text)}</code></li>`).join("")||'<li class="layout-hint">No lines yet</li>'}</ol>`;
  }
  if(widget.type==="providers"){
    const providers=await widgetData(cache,"/api/v1/providers",runId);
    return `<table class="settings-table"><tbody>${(providers.providers||[]).map((provider)=>{const ratio=successRatio(provider);
      return `<tr><td><b>${esc(provider.provider_name)}</b></td><td><span class="state-badge ${tone(provider.status)}">${esc(provider.status)}</span></td><td>${ratio===null?"N/A":esc(pct(ratio))}</td><td>${esc(fmt(provider.failures))} fail</td></tr>`;}).join("")}</tbody></table>`;
  }
  if(widget.type==="token"){
    if(!config.address) return '<span class="layout-hint">Pick a token in ⚙ settings</span>';
    const token=await fetchOnce(cache,runPath(`/api/v1/tokens/${encodeURIComponent(config.address)}`,runId));
    if(token?.__error||token?.error) return '<span class="layout-hint">Token not evaluated in this run</span>';
    const identity=tokenIdentity(token);
    return `<div class="token-widget">${avatar(token,true)}<div><h4>${esc(identity.name||tokenLabel(token))} <span>${identity.symbol?`$${esc(identity.symbol)}`:""}</span></h4><code>${esc(token.token)} · ${esc(token.chain)}</code></div></div>`+
      `<div class="why-metrics">${whyMetric("decision",fmt(token.analytical_decision),tone(token.analytical_decision))}${whyMetric("score",fmt(token.aggregate_score,2))}${whyMetric("confidence",fmt(token.confidence,2))}${whyMetric("risk",fmt(token.risk_verdict),tone(token.risk_verdict))}${whyMetric("mkt cap",compactMoney(token.market?.market_cap_usd))}${whyMetric("liquidity",compactMoney(token.market?.liquidity_usd))}${whyMetric("updated",shortTime(token.timestamp))}</div>`;
  }
  if(widget.type==="distribution"){
    const analytics=await widgetData(cache,"/api/v1/analytics",runId);
    const decision=analytics.distributions?.decision||{};
    return `<div class="distribution-layout">${`<div class="decision-donut">${distributionDonut(decision)}</div>`}<div class="bar-list">${Object.entries(decision).map(([name,value])=>`<div class="bar-item"><span>${esc(name)}</span><strong>${esc(fmt(value))}</strong></div>`).join("")}</div></div>`;
  }
  if(widget.type==="activity"){
    const activity=await widgetData(cache,"/api/v1/activity?limit=200",runId);
    const events=(activity.events||[]).filter((event)=>config.category==="ALL"||event.category===config.category).slice(0,config.limit);
    return `<ol class="widget-list">${events.map((event)=>`<li><span class="state-badge ${tone(event.status)}">${esc(event.status||event.category)}</span><b>${esc(event.type)}</b><small>${esc(shortTime(event.timestamp))}</small></li>`).join("")||'<li class="layout-hint">No events for this filter</li>'}</ol>`;
  }
  if(widget.type==="tokens"){
    const payload=await widgetData(cache,tokenFeedPath(config.chain,config.decision,config.limit),runId);
    const tokens=payload.tokens||[];
    return `<ol class="widget-list">${tokens.map((token)=>{const identity=tokenIdentity(token);
      return `<li>${avatar(token)}<b>${esc(identity.symbol||identity.name||token.token)}</b><small>${esc(compactMoney(token.market?.market_cap_usd))}</small><span class="state-badge ${tone(token.analytical_decision)}">${esc(token.analytical_decision||"N/A")}</span></li>`;}).join("")||'<li class="layout-hint">No tokens for this filter</li>'}</ol>`;
  }
  return '<span class="layout-hint">Unknown widget</span>';
}

function mutateBoard(mutator){
  const doc=JSON.parse(JSON.stringify(boardState.doc)); const board=doc.boards.find((item)=>item.id===boardState.active);
  if(!board) return null;
  mutator(board,doc); return doc;
}

async function commitBoards(doc,message){
  if(doc&&await saveBoards(doc)){ if(message) boardMessage(message); renderBoardShell(); }
}

function removeWidget(widgetId){
  commitBoards(mutateBoard((board)=>{ board.widgets=board.widgets.filter((widget)=>widget.id!==widgetId); }),"Widget removed.");
}

async function openWidgetDialog(widgetId,newType=null){
  const board=activeBoard(); if(!board) return;
  const existing=board.widgets.find((widget)=>widget.id===widgetId);
  const type=existing?.type||newType; const spec=boardState.catalog[type]||{}; const config=existing?.config||{};
  const runs=(await api("/api/v1/runs").catch(()=>({runs:[]}))).runs||[];
  const runId=config.run_id||selectedRun;
  const [logs,tokens]=await Promise.all([
    spec.service?api(runPath("/api/v1/logs",runId)).catch(()=>({services:[]})):null,
    spec.address?api(runPath("/api/v1/tokens?limit=50",runId)).catch(()=>({tokens:[]})):null,
  ]);
  const field=(name,{kind,rule,default:fallback})=>{
    const value=config[name]??fallback;
    if(kind==="choice") return `<select name="${esc(name)}">${rule.map((choice)=>`<option value="${esc(choice)}" ${choice===value?"selected":""}>${esc(KPI_LABELS[choice]||choice)}</option>`).join("")}</select>`;
    if(kind==="int") return `<input name="${esc(name)}" type="number" min="${rule[0]}" max="${rule[1]}" step="1" value="${esc(value)}">`;
    if(kind==="service") return `<select name="${esc(name)}">${(logs?.services||[]).map((service)=>`<option value="${esc(service.name)}" ${service.name===value?"selected":""}>${esc(service.name)}</option>`).join("")||`<option value="${esc(value)}">${esc(value||"no services")}</option>`}</select>`;
    return `<select name="${esc(name)}"><option value="">— choose a token —</option>${(tokens?.tokens||[]).map((token)=>{const identity=tokenIdentity(token);return `<option value="${esc(token.address)}" ${token.address===value?"selected":""}>${esc(identity.symbol||identity.name||token.token)} · ${esc(token.token)} · ${esc(token.chain)}</option>`;}).join("")}</select>`;
  };
  $("#widget-dialog-title").textContent=`${WIDGET_LABELS[type]||type} settings`;
  $("#widget-form-fields").innerHTML=
    `<label><span>Title</span><input name="title" maxlength="60" value="${esc(config.title||"")}" placeholder="${esc(WIDGET_LABELS[type]||type)}"></label>`+
    `<label><span>Run</span><select name="run_id"><option value="">Selected run (follows the top bar)</option>${runs.map((run)=>`<option value="${esc(run.run_id)}" ${run.run_id===config.run_id?"selected":""}>${esc(run.status)} · ${esc(run.run_id)}</option>`).join("")}</select></label>`+
    Object.entries(spec).map(([name,rule])=>`<label><span>${esc(name)}</span>${field(name,rule)}</label>`).join("");
  const dialog=$("#widget-dialog");
  $("#widget-form").onsubmit=async(event)=>{
    event.preventDefault();
    const data=new FormData($("#widget-form")); const nextConfig={};
    for(const [name,raw] of data.entries()){
      if(raw==="") continue;
      nextConfig[name]=spec[name]?.kind==="int"?Number(raw):raw;
    }
    const doc=mutateBoard((target)=>{
      if(existing){ target.widgets.find((widget)=>widget.id===existing.id).config=nextConfig; return; }
      const taken=new Set(target.widgets.map((widget)=>widget.id));
      target.widgets.push({id:slug(`w-${type}`,taken),type,span:WIDGET_DEFAULT_SPAN[type]||4,height:type==="logs"||type==="tokens"||type==="activity"?360:null,config:nextConfig});
    });
    dialog.close();
    await commitBoards(doc,existing?"Widget updated.":"Widget added.");
  };
  dialog.showModal();
}

function startBoardResize(event,element){
  if(!boardState.editing) return;
  event.preventDefault();
  const grid=$("#board-grid"); const gap=parseFloat(getComputedStyle(grid).columnGap)||10;
  const column=(grid.clientWidth-gap*11)/12; const rect=element.getBoundingClientRect();
  let span=null; let height=null;
  const move=(moveEvent)=>{
    span=Math.max(2,Math.min(12,Math.round((moveEvent.clientX-rect.left+gap)/(column+gap))));
    height=Math.max(120,Math.min(2400,Math.round((moveEvent.clientY-rect.top)/20)*20));
    element.style.setProperty("--widget-span",String(span)); element.style.setProperty("--widget-height",`${height}px`); element.dataset.sized="true";
  };
  const end=()=>{
    window.removeEventListener("pointermove",move); window.removeEventListener("pointerup",end); window.removeEventListener("pointercancel",end);
    if(span===null) return;
    commitBoards(mutateBoard((board)=>{ const widget=board.widgets.find((item)=>item.id===element.dataset.boardWidget); widget.span=span; widget.height=height; }));
  };
  window.addEventListener("pointermove",move); window.addEventListener("pointerup",end); window.addEventListener("pointercancel",end);
}

$("#board-grid").addEventListener("dragstart",(event)=>{
  const widget=event.target.closest?.("[data-board-widget]");
  if(!boardState.editing||!widget){ event.preventDefault(); return; }
  event.dataTransfer.setData("text/plain",widget.dataset.boardWidget); widget.classList.add("widget-dragging");
});
$("#board-grid").addEventListener("dragend",()=>$$("[data-board-widget]").forEach((element)=>{element.draggable=false;element.classList.remove("widget-dragging","widget-drop-target");}));
$("#board-grid").addEventListener("dragover",(event)=>{
  const target=event.target.closest?.("[data-board-widget]"); if(!boardState.editing||!target) return;
  event.preventDefault(); $$("[data-board-widget]").forEach((element)=>element.classList.toggle("widget-drop-target",element===target));
});
$("#board-grid").addEventListener("drop",(event)=>{
  const target=event.target.closest?.("[data-board-widget]"); const source=event.dataTransfer.getData("text/plain");
  if(!boardState.editing||!target||!source||source===target.dataset.boardWidget) return;
  event.preventDefault();
  const rect=target.getBoundingClientRect(); const after=event.clientX>rect.left+rect.width/2;
  commitBoards(mutateBoard((board)=>{
    const moving=board.widgets.find((widget)=>widget.id===source); board.widgets=board.widgets.filter((widget)=>widget.id!==source);
    board.widgets.splice(board.widgets.findIndex((widget)=>widget.id===target.dataset.boardWidget)+(after?1:0),0,moving);
  }));
});

$("#board-new").addEventListener("click",async()=>{
  const name=prompt("Board name","Campaign")?.trim(); if(!name) return;
  const doc=JSON.parse(JSON.stringify(boardState.doc)); const id=slug(name,new Set(doc.boards.map((board)=>board.id)));
  doc.boards.push({id,name:name.slice(0,40),widgets:starterWidgets()});
  if(await saveBoards(doc)){ boardState.active=id; try{ localStorage.setItem("m3m3-active-board",id); }catch(_error){ /* page only */ } boardMessage(`Board "${name}" created with starter widgets.`); renderBoardShell(); }
});
$("#board-edit").addEventListener("click",()=>{ boardState.editing=!boardState.editing; renderBoardShell(); });
$("#board-add-widget").addEventListener("click",()=>openWidgetDialog(null,$("#board-widget-type").value));
$("#board-rename").addEventListener("click",()=>{
  const board=activeBoard(); const name=prompt("New board name",board?.name)?.trim(); if(!board||!name) return;
  commitBoards(mutateBoard((target)=>{ target.name=name.slice(0,40); }),"Board renamed.");
});
$("#board-delete").addEventListener("click",async()=>{
  const board=activeBoard(); if(!board||!confirm(`Delete board "${board.name}"?`)) return;
  const doc=JSON.parse(JSON.stringify(boardState.doc)); doc.boards=doc.boards.filter((item)=>item.id!==board.id);
  if(await saveBoards(doc)){ boardState.active=doc.boards[0]?.id||null; boardState.editing=false; boardMessage("Board deleted."); renderBoardShell(); }
});
$("#board-export").addEventListener("click",()=>{
  const board=activeBoard(); if(!board) return;
  const blob=new Blob([JSON.stringify({schema_version:"m3m3-dashboard-board-export/v1",board},null,2)],{type:"application/json"});
  const link=document.createElement("a"); link.href=URL.createObjectURL(blob); link.download=`m3m3-board-${board.id}.json`; link.click();
  setTimeout(()=>URL.revokeObjectURL(link.href),1000);
});
$("#board-import").addEventListener("change",async(event)=>{
  const file=event.target.files[0]; event.target.value=""; if(!file) return;
  if(file.size>64*1024) return boardMessage("Import file is too large (64 KB max).","bad");
  let parsed; try{ parsed=JSON.parse(await file.text()); }catch(_error){ return boardMessage("Import file is not valid JSON.","bad"); }
  const incoming=parsed?.board||parsed;
  if(!incoming||!Array.isArray(incoming.widgets)) return boardMessage("Import file has no board.","bad");
  const doc=JSON.parse(JSON.stringify(boardState.doc)); const id=slug(incoming.name||incoming.id||"imported",new Set(doc.boards.map((board)=>board.id)));
  doc.boards.push({id,name:String(incoming.name||"Imported").slice(0,40),widgets:incoming.widgets});
  if(await saveBoards(doc)){ boardState.active=id; boardMessage(`Board "${incoming.name||id}" imported.`); renderBoardShell(); }
});
$("#widget-cancel").addEventListener("click",()=>$("#widget-dialog").close());

function startBoards(){
  loadBoards().catch((error)=>boardMessage(`Boards unavailable: ${error.message}`,"bad"));
  clearInterval(boardState.timer); boardState.timer=setInterval(refreshBoardData,BOARD_REFRESH_MS);
}
function stopBoards(){ clearInterval(boardState.timer); boardState.timer=null; }
init();
