(()=>{
 const stamp=()=>new Date().toISOString();
 const uid=()=>globalThis.crypto?.randomUUID?.()||`${Date.now()}-${Math.random().toString(36).slice(2)}-${Math.random().toString(36).slice(2)}`;
 function prepare(r){if(!r.attemptId)r.attemptId=uid();if(!r.completedAt)r.completedAt=stamp();r.schemaVersion=1;return r}
 function download(r){const a=document.createElement('a');const u=URL.createObjectURL(new Blob([JSON.stringify(prepare(r),null,2)],{type:'application/json'}));a.href=u;a.download=`bwipo_av${r.assessment}_${r.attemptId}.json`;a.click();setTimeout(()=>URL.revokeObjectURL(u),1000)}
 function register(r){prepare(r);const panel=document.createElement('div');panel.className='note';panel.style.cssText='padding:14px;margin:14px 0;background:#eaf4f5;border:1px solid #b4d8dc;border-radius:10px;color:#163d49';const label=document.createElement('p');label.textContent='Resultado concluído. Exporte o JSON para o supervisor.';const b=document.createElement('button');b.textContent='Exportar resultado para o supervisor';b.type='button';b.onclick=()=>download(r);panel.append(label,b);const target=document.querySelector('.feedback,.card,.welcome')||document.body;const actions=target.querySelector('.actions');if(actions)actions.after(panel);else target.prepend(panel);
 if(!/^https?:$/.test(location.protocol))return;
 const retry=document.createElement('button');retry.type='button';retry.textContent='Tentar enviar novamente';retry.hidden=true;retry.style.marginLeft='8px';panel.append(retry);
 async function send(){retry.hidden=true;label.textContent='Enviando resultado à central…';try{const res=await fetch('/simulador/api/results',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(r)});if(!res.ok)throw Error('Servidor indisponível');const out=await res.json();if(!out.ok)throw Error('Falha na confirmação');label.textContent='Resultado registrado na central do supervisor. Você pode guardar uma cópia.';}catch(e){label.textContent='Não foi possível enviar à central. Exporte o JSON e entregue ao supervisor ou tente novamente.';retry.hidden=false;}}retry.onclick=send;send(); }
 window.BwipoResults={prepare,register,download};
})();
