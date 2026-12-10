var UD=Object.defineProperty,HD=Object.defineProperties;var zD=Object.getOwnPropertyDescriptors;var Ov=Object.getOwnPropertySymbols;var $D=Object.prototype.hasOwnProperty,WD=Object.prototype.propertyIsEnumerable;var Fv=(t,n,e)=>n in t?UD(t,n,{enumerable:!0,configurable:!0,writable:!0,value:e}):t[n]=e,y=(t,n)=>{for(var e in n||={})$D.call(n,e)&&Fv(t,e,n[e]);if(Ov)for(var e of Ov(n))WD.call(n,e)&&Fv(t,e,n[e]);return t},X=(t,n)=>HD(t,zD(n));var $a=[null],ac=[!1],Ci=1,GD=null,Ze=Symbol("SIGNAL");function O(t){let n=$a[0];return $a[0]=t,n}function sc(){return $a[0]}var Hr={version:0,lastCleanEpoch:0,dirty:!1,producers:void 0,producersTail:void 0,consumers:void 0,consumersTail:void 0,recomputing:!1,consumerAllowSignalWrites:!1,consumerIsAlwaysLive:!1,kind:"unknown",producerMustRecompute:()=>!1,producerRecomputeValue:()=>{},consumerMarkedDirty:()=>{},consumerOnSignalRead:()=>{}};function cr(t){if(ac[0])throw new Error("");let n=$a[0];if(n===null)return;n.consumerOnSignalRead(t);let e=n.producersTail;if(e!==void 0&&e.producer===t)return;let r,i=n.recomputing;if(i&&(r=e!==void 0?e.nextProducer:n.producers,r!==void 0&&r.producer===t)){n.producersTail=r,r.lastReadVersion=t.version,r.knownValidAtEpoch=Ci;return}let o=t.consumersTail;if(o!==void 0&&o.consumer===n&&(!i||o.knownValidAtEpoch===Ci))return;let a=Io(n),s={producer:t,consumer:n,nextProducer:r,prevConsumer:void 0,knownValidAtEpoch:Ci,lastReadVersion:t.version,nextConsumer:void 0};n.producersTail=s,e!==void 0?e.nextProducer=s:n.producers=s,a&&jv(t,s)}function Pv(){Ci++}function zr(t){if(!(Io(t)&&!t.dirty)&&!(!t.dirty&&t.lastCleanEpoch===Ci)){if(!t.producerMustRecompute(t)&&!Do(t)){Eo(t);return}t.producerRecomputeValue(t),Eo(t)}}function am(t){if(t.consumers===void 0)return;let n=ac[0];ac[0]=!0;try{for(let e=t.consumers;e!==void 0;e=e.nextConsumer){let r=e.consumer;r.dirty||qD(r)}}finally{ac[0]=n}}function sm(){return $a[0]?.consumerAllowSignalWrites!==!1}function qD(t){t.dirty=!0,am(t),t.consumerMarkedDirty?.(t)}function Eo(t){t.dirty=!1,t.lastCleanEpoch=Ci}function dr(t){return t&&Lv(t),O(t)}function Lv(t){if(t.producersTail?.knownValidAtEpoch===Ci){let n=t.producers;for(;n!==void 0;)n.knownValidAtEpoch=null,n=n.nextProducer}t.producersTail=void 0,t.recomputing=!0}function $r(t,n){O(n),t&&Vv(t)}function Vv(t){t.recomputing=!1;let n=t.producersTail,e=n!==void 0?n.nextProducer:t.producers;if(e!==void 0){if(Io(t))do e=lm(e);while(e!==void 0);n!==void 0?n.nextProducer=void 0:t.producers=void 0}}function Do(t){for(let n=t.producers;n!==void 0;n=n.nextProducer){let e=n.producer,r=n.lastReadVersion;if(r!==e.version||(zr(e),r!==e.version))return!0}return!1}function Wr(t){if(Io(t)){let n=t.producers;for(;n!==void 0;)n=lm(n)}t.producers=void 0,t.producersTail=void 0,t.consumers=void 0,t.consumersTail=void 0}function jv(t,n){let e=t.consumersTail,r=Io(t);if(e!==void 0?(n.nextConsumer=e.nextConsumer,e.nextConsumer=n):(n.nextConsumer=void 0,t.consumers=n),n.prevConsumer=e,t.consumersTail=n,!r)for(let i=t.producers;i!==void 0;i=i.nextProducer)jv(i.producer,i)}function lm(t){let n=t.producer,e=t.nextProducer,r=t.nextConsumer,i=t.prevConsumer;if(t.nextConsumer=void 0,t.prevConsumer=void 0,r!==void 0?r.prevConsumer=i:n.consumersTail=i,i!==void 0)i.nextConsumer=r;else if(n.consumers=r,!Io(n)){let o=n.producers;for(;o!==void 0;)o=lm(o)}return e}function Io(t){return t.consumerIsAlwaysLive||t.consumers!==void 0}function Wa(t){GD?.(t)}function Ga(t,n){return Object.is(t,n)}function qa(t,n){let e=Object.create(YD);e.computation=t,n!==void 0&&(e.equal=n);let r=()=>{if(zr(e),cr(e),e.value===hn)throw e.error;return e.value};return r[Ze]=e,Wa(e),r}var wi=Symbol("UNSET"),Si=Symbol("COMPUTING"),hn=Symbol("ERRORED"),YD=X(y({},Hr),{value:wi,dirty:!0,error:null,equal:Ga,kind:"computed",producerMustRecompute(t){return t.value===wi||t.value===Si},producerRecomputeValue(t){if(t.value===Si)throw new Error("");let n=t.value;t.value=Si;let e=dr(t),r,i=!1;try{r=t.computation(),O(null),i=n!==wi&&n!==hn&&r!==hn&&t.equal(n,r)}catch(o){r=hn,t.error=o}finally{$r(t,e)}if(i){t.value=n;return}t.value=r,t.version++}});function KD(){throw new Error}var Bv=KD;function Uv(t){Bv(t)}function cm(t){Bv=t}var ZD=null;function dm(t,n){let e=Object.create(Mo);e.value=t,n!==void 0&&(e.equal=n);let r=()=>Hv(e);return r[Ze]=e,Wa(e),[r,a=>Gr(e,a),a=>lc(e,a)]}function Hv(t){return cr(t),t.value}function Gr(t,n){sm()||Uv(t),t.equal(t.value,n)||(t.value=n,XD(t))}function lc(t,n){sm()||Uv(t),Gr(t,n(t.value))}var Mo=X(y({},Hr),{equal:Ga,value:void 0,kind:"signal"});function XD(t){t.version++,Pv(),am(t),ZD?.(t)}var um=X(y({},Hr),{consumerIsAlwaysLive:!0,consumerAllowSignalWrites:!0,dirty:!0,kind:"effect"});function fm(t){if(t.dirty=!1,t.version>0&&!Do(t))return;t.version++;let n=dr(t);try{t.cleanup(),t.fn()}finally{$r(t,n)}}var mm=[void 0];function cc(){return mm[0]}function $n(t){let n=mm[0];return mm[0]=t,n}var zv=Symbol("NotFound");function ko(t){return t===zv||t?.name==="\u0275NotFound"}function pm(t,n,e){let r=Object.create(QD);r.source=t,r.computation=n,e!=null&&(r.equal=e);let o=()=>{if(zr(r),cr(r),r.value===hn)throw r.error;return r.value};return o[Ze]=r,Wa(r),o}function hm(t,n){zr(t),Gr(t,n),Eo(t)}function $v(t,n){if(zr(t),t.value===hn)throw t.error;lc(t,n),Eo(t)}var QD=X(y({},Hr),{value:wi,dirty:!0,error:null,equal:Ga,kind:"linkedSignal",producerMustRecompute(t){return t.value===wi||t.value===Si},producerRecomputeValue(t){if(t.value===Si)throw new Error("");let n=t.value;t.value=Si;let e=dr(t),r,i=!1;try{let o=t.source(),a=n!==wi&&n!==hn,s=a?{source:t.sourceValue,value:n}:void 0;r=t.computation(o,s),t.sourceValue=o,O(null),i=a&&r!==hn&&t.equal(n,r)}catch(o){r=hn,t.error=o}finally{$r(t,e)}if(i){t.value=n;return}t.value=r,t.version++}});function Wv(t){let n=O(null);try{return t()}finally{O(n)}}function de(t){return typeof t=="function"}function No(t){let e=t(r=>{Error.call(r),r.stack=new Error().stack});return e.prototype=Object.create(Error.prototype),e.prototype.constructor=e,e}var dc=No(t=>function(e){t(this),this.message=e?`${e.length} errors occurred during unsubscription:
${e.map((r,i)=>`${i+1}) ${r.toString()}`).join(`
  `)}`:"",this.name="UnsubscriptionError",this.errors=e});function Ei(t,n){if(t){let e=t.indexOf(n);0<=e&&t.splice(e,1)}}var be=class t{constructor(n){this.initialTeardown=n,this.closed=!1,this._parentage=null,this._finalizers=null}unsubscribe(){let n;if(!this.closed){this.closed=!0;let{_parentage:e}=this;if(e)if(this._parentage=null,Array.isArray(e))for(let o of e)o.remove(this);else e.remove(this);let{initialTeardown:r}=this;if(de(r))try{r()}catch(o){n=o instanceof dc?o.errors:[o]}let{_finalizers:i}=this;if(i){this._finalizers=null;for(let o of i)try{Gv(o)}catch(a){n=n??[],a instanceof dc?n=[...n,...a.errors]:n.push(a)}}if(n)throw new dc(n)}}add(n){var e;if(n&&n!==this)if(this.closed)Gv(n);else{if(n instanceof t){if(n.closed||n._hasParent(this))return;n._addParent(this)}(this._finalizers=(e=this._finalizers)!==null&&e!==void 0?e:[]).push(n)}}_hasParent(n){let{_parentage:e}=this;return e===n||Array.isArray(e)&&e.includes(n)}_addParent(n){let{_parentage:e}=this;this._parentage=Array.isArray(e)?(e.push(n),e):e?[e,n]:n}_removeParent(n){let{_parentage:e}=this;e===n?this._parentage=null:Array.isArray(e)&&Ei(e,n)}remove(n){let{_finalizers:e}=this;e&&Ei(e,n),n instanceof t&&n._removeParent(this)}};be.EMPTY=(()=>{let t=new be;return t.closed=!0,t})();var gm=be.EMPTY;function uc(t){return t instanceof be||t&&"closed"in t&&de(t.remove)&&de(t.add)&&de(t.unsubscribe)}function Gv(t){de(t)?t():t.unsubscribe()}var Tn={onUnhandledError:null,onStoppedNotification:null,Promise:void 0,useDeprecatedSynchronousErrorHandling:!1,useDeprecatedNextContext:!1};var To={setTimeout(t,n,...e){let{delegate:r}=To;return r?.setTimeout?r.setTimeout(t,n,...e):setTimeout(t,n,...e)},clearTimeout(t){let{delegate:n}=To;return(n?.clearTimeout||clearTimeout)(t)},delegate:void 0};function fc(t){To.setTimeout(()=>{let{onUnhandledError:n}=Tn;if(n)n(t);else throw t})}function Ya(){}var qv=bm("C",void 0,void 0);function Yv(t){return bm("E",void 0,t)}function Kv(t){return bm("N",t,void 0)}function bm(t,n,e){return{kind:t,value:n,error:e}}var Di=null;function Ao(t){if(Tn.useDeprecatedSynchronousErrorHandling){let n=!Di;if(n&&(Di={errorThrown:!1,error:null}),t(),n){let{errorThrown:e,error:r}=Di;if(Di=null,e)throw r}}else t()}function Zv(t){Tn.useDeprecatedSynchronousErrorHandling&&Di&&(Di.errorThrown=!0,Di.error=t)}var Ii=class extends be{constructor(n){super(),this.isStopped=!1,n?(this.destination=n,uc(n)&&n.add(this)):this.destination=tI}static create(n,e,r){return new ur(n,e,r)}next(n){this.isStopped?ym(Kv(n),this):this._next(n)}error(n){this.isStopped?ym(Yv(n),this):(this.isStopped=!0,this._error(n))}complete(){this.isStopped?ym(qv,this):(this.isStopped=!0,this._complete())}unsubscribe(){this.closed||(this.isStopped=!0,super.unsubscribe(),this.destination=null)}_next(n){this.destination.next(n)}_error(n){try{this.destination.error(n)}finally{this.unsubscribe()}}_complete(){try{this.destination.complete()}finally{this.unsubscribe()}}},JD=Function.prototype.bind;function vm(t,n){return JD.call(t,n)}var _m=class{constructor(n){this.partialObserver=n}next(n){let{partialObserver:e}=this;if(e.next)try{e.next(n)}catch(r){mc(r)}}error(n){let{partialObserver:e}=this;if(e.error)try{e.error(n)}catch(r){mc(r)}else mc(n)}complete(){let{partialObserver:n}=this;if(n.complete)try{n.complete()}catch(e){mc(e)}}},ur=class extends Ii{constructor(n,e,r){super();let i;if(de(n)||!n)i={next:n??void 0,error:e??void 0,complete:r??void 0};else{let o;this&&Tn.useDeprecatedNextContext?(o=Object.create(n),o.unsubscribe=()=>this.unsubscribe(),i={next:n.next&&vm(n.next,o),error:n.error&&vm(n.error,o),complete:n.complete&&vm(n.complete,o)}):i=n}this.destination=new _m(i)}};function mc(t){Tn.useDeprecatedSynchronousErrorHandling?Zv(t):fc(t)}function eI(t){throw t}function ym(t,n){let{onStoppedNotification:e}=Tn;e&&To.setTimeout(()=>e(t,n))}var tI={closed:!0,next:Ya,error:eI,complete:Ya};var Ro=typeof Symbol=="function"&&Symbol.observable||"@@observable";function en(t){return t}function pc(...t){return xm(t)}function xm(t){return t.length===0?en:t.length===1?t[0]:function(e){return t.reduce((r,i)=>i(r),e)}}var ne=class t{constructor(n){n&&(this._subscribe=n)}lift(n){let e=new t;return e.source=this,e.operator=n,e}subscribe(n,e,r){let i=rI(n)?n:new ur(n,e,r);return Ao(()=>{let{operator:o,source:a}=this;i.add(o?o.call(i,a):a?this._subscribe(i):this._trySubscribe(i))}),i}_trySubscribe(n){try{return this._subscribe(n)}catch(e){n.error(e)}}forEach(n,e){return e=Xv(e),new e((r,i)=>{let o=new ur({next:a=>{try{n(a)}catch(s){i(s),o.unsubscribe()}},error:i,complete:r});this.subscribe(o)})}_subscribe(n){var e;return(e=this.source)===null||e===void 0?void 0:e.subscribe(n)}[Ro](){return this}pipe(...n){return xm(n)(this)}toPromise(n){return n=Xv(n),new n((e,r)=>{let i;this.subscribe(o=>i=o,o=>r(o),()=>e(i))})}};ne.create=t=>new ne(t);function Xv(t){var n;return(n=t??Tn.Promise)!==null&&n!==void 0?n:Promise}function nI(t){return t&&de(t.next)&&de(t.error)&&de(t.complete)}function rI(t){return t&&t instanceof Ii||nI(t)&&uc(t)}function iI(t){return de(t?.lift)}function ue(t){return n=>{if(iI(n))return n.lift(function(e){try{return t(e,this)}catch(r){this.error(r)}});throw new TypeError("Unable to lift unknown Observable type")}}function me(t,n,e,r,i){return new Cm(t,n,e,r,i)}var Cm=class extends Ii{constructor(n,e,r,i,o,a){super(n),this.onFinalize=o,this.shouldUnsubscribe=a,this._next=e?function(s){try{e(s)}catch(l){n.error(l)}}:super._next,this._error=i?function(s){try{i(s)}catch(l){n.error(l)}finally{this.unsubscribe()}}:super._error,this._complete=r?function(){try{r()}catch(s){n.error(s)}finally{this.unsubscribe()}}:super._complete}unsubscribe(){var n;if(!this.shouldUnsubscribe||this.shouldUnsubscribe()){let{closed:e}=this;super.unsubscribe(),!e&&((n=this.onFinalize)===null||n===void 0||n.call(this))}}};var Qv=No(t=>function(){t(this),this.name="ObjectUnsubscribedError",this.message="object unsubscribed"});var D=class extends ne{constructor(){super(),this.closed=!1,this.currentObservers=null,this.observers=[],this.isStopped=!1,this.hasError=!1,this.thrownError=null}lift(n){let e=new hc(this,this);return e.operator=n,e}_throwIfClosed(){if(this.closed)throw new Qv}next(n){Ao(()=>{if(this._throwIfClosed(),!this.isStopped){this.currentObservers||(this.currentObservers=Array.from(this.observers));for(let e of this.currentObservers)e.next(n)}})}error(n){Ao(()=>{if(this._throwIfClosed(),!this.isStopped){this.hasError=this.isStopped=!0,this.thrownError=n;let{observers:e}=this;for(;e.length;)e.shift().error(n)}})}complete(){Ao(()=>{if(this._throwIfClosed(),!this.isStopped){this.isStopped=!0;let{observers:n}=this;for(;n.length;)n.shift().complete()}})}unsubscribe(){this.isStopped=this.closed=!0,this.observers=this.currentObservers=null}get observed(){var n;return((n=this.observers)===null||n===void 0?void 0:n.length)>0}_trySubscribe(n){return this._throwIfClosed(),super._trySubscribe(n)}_subscribe(n){return this._throwIfClosed(),this._checkFinalizedStatuses(n),this._innerSubscribe(n)}_innerSubscribe(n){let{hasError:e,isStopped:r,observers:i}=this;return e||r?gm:(this.currentObservers=null,i.push(n),new be(()=>{this.currentObservers=null,Ei(i,n)}))}_checkFinalizedStatuses(n){let{hasError:e,thrownError:r,isStopped:i}=this;e?n.error(r):i&&n.complete()}asObservable(){let n=new ne;return n.source=this,n}};D.create=(t,n)=>new hc(t,n);var hc=class extends D{constructor(n,e){super(),this.destination=n,this.source=e}next(n){var e,r;(r=(e=this.destination)===null||e===void 0?void 0:e.next)===null||r===void 0||r.call(e,n)}error(n){var e,r;(r=(e=this.destination)===null||e===void 0?void 0:e.error)===null||r===void 0||r.call(e,n)}complete(){var n,e;(e=(n=this.destination)===null||n===void 0?void 0:n.complete)===null||e===void 0||e.call(n)}_subscribe(n){var e,r;return(r=(e=this.source)===null||e===void 0?void 0:e.subscribe(n))!==null&&r!==void 0?r:gm}};var rt=class extends D{constructor(n){super(),this._value=n}get value(){return this.getValue()}_subscribe(n){let e=super._subscribe(n);return!e.closed&&n.next(this._value),e}getValue(){let{hasError:n,thrownError:e,_value:r}=this;if(n)throw e;return this._throwIfClosed(),r}next(n){super.next(this._value=n)}};var Ka={now(){return(Ka.delegate||Date).now()},delegate:void 0};var gc=class extends D{constructor(n=1/0,e=1/0,r=Ka){super(),this._bufferSize=n,this._windowTime=e,this._timestampProvider=r,this._buffer=[],this._infiniteTimeWindow=!0,this._infiniteTimeWindow=e===1/0,this._bufferSize=Math.max(1,n),this._windowTime=Math.max(1,e)}next(n){let{isStopped:e,_buffer:r,_infiniteTimeWindow:i,_timestampProvider:o,_windowTime:a}=this;e||(r.push(n),!i&&r.push(o.now()+a)),this._trimBuffer(),super.next(n)}_subscribe(n){this._throwIfClosed(),this._trimBuffer();let e=this._innerSubscribe(n),{_infiniteTimeWindow:r,_buffer:i}=this,o=i.slice();for(let a=0;a<o.length&&!n.closed;a+=r?1:2)n.next(o[a]);return this._checkFinalizedStatuses(n),e}_trimBuffer(){let{_bufferSize:n,_timestampProvider:e,_buffer:r,_infiniteTimeWindow:i}=this,o=(i?1:2)*n;if(n<1/0&&o<r.length&&r.splice(0,r.length-o),!i){let a=e.now(),s=0;for(let l=1;l<r.length&&r[l]<=a;l+=2)s=l;s&&r.splice(0,s+1)}}};var bc=class extends be{constructor(n,e){super()}schedule(n,e=0){return this}};var Za={setInterval(t,n,...e){let{delegate:r}=Za;return r?.setInterval?r.setInterval(t,n,...e):setInterval(t,n,...e)},clearInterval(t){let{delegate:n}=Za;return(n?.clearInterval||clearInterval)(t)},delegate:void 0};var vc=class extends bc{constructor(n,e){super(n,e),this.scheduler=n,this.work=e,this.pending=!1}schedule(n,e=0){var r;if(this.closed)return this;this.state=n;let i=this.id,o=this.scheduler;return i!=null&&(this.id=this.recycleAsyncId(o,i,e)),this.pending=!0,this.delay=e,this.id=(r=this.id)!==null&&r!==void 0?r:this.requestAsyncId(o,this.id,e),this}requestAsyncId(n,e,r=0){return Za.setInterval(n.flush.bind(n,this),r)}recycleAsyncId(n,e,r=0){if(r!=null&&this.delay===r&&this.pending===!1)return e;e!=null&&Za.clearInterval(e)}execute(n,e){if(this.closed)return new Error("executing a cancelled action");this.pending=!1;let r=this._execute(n,e);if(r)return r;this.pending===!1&&this.id!=null&&(this.id=this.recycleAsyncId(this.scheduler,this.id,null))}_execute(n,e){let r=!1,i;try{this.work(n)}catch(o){r=!0,i=o||new Error("Scheduled action threw falsy error")}if(r)return this.unsubscribe(),i}unsubscribe(){if(!this.closed){let{id:n,scheduler:e}=this,{actions:r}=e;this.work=this.state=this.scheduler=null,this.pending=!1,Ei(r,this),n!=null&&(this.id=this.recycleAsyncId(e,n,null)),this.delay=null,super.unsubscribe()}}};var Oo=class t{constructor(n,e=t.now){this.schedulerActionCtor=n,this.now=e}schedule(n,e=0,r){return new this.schedulerActionCtor(this,n).schedule(r,e)}};Oo.now=Ka.now;var yc=class extends Oo{constructor(n,e=Oo.now){super(n,e),this.actions=[],this._active=!1}flush(n){let{actions:e}=this;if(this._active){e.push(n);return}let r;this._active=!0;do if(r=n.execute(n.state,n.delay))break;while(n=e.shift());if(this._active=!1,r){for(;n=e.shift();)n.unsubscribe();throw r}}};var Xa=new yc(vc),Jv=Xa;var Ge=new ne(t=>t.complete());function _c(t){return t&&de(t.schedule)}function wm(t){return t[t.length-1]}function xc(t){return de(wm(t))?t.pop():void 0}function Wn(t){return _c(wm(t))?t.pop():void 0}function ey(t,n){return typeof wm(t)=="number"?t.pop():n}function ny(t,n,e,r){function i(o){return o instanceof e?o:new e(function(a){a(o)})}return new(e||(e=Promise))(function(o,a){function s(d){try{c(r.next(d))}catch(u){a(u)}}function l(d){try{c(r.throw(d))}catch(u){a(u)}}function c(d){d.done?o(d.value):i(d.value).then(s,l)}c((r=r.apply(t,n||[])).next())})}function ty(t){var n=typeof Symbol=="function"&&Symbol.iterator,e=n&&t[n],r=0;if(e)return e.call(t);if(t&&typeof t.length=="number")return{next:function(){return t&&r>=t.length&&(t=void 0),{value:t&&t[r++],done:!t}}};throw new TypeError(n?"Object is not iterable.":"Symbol.iterator is not defined.")}function Mi(t){return this instanceof Mi?(this.v=t,this):new Mi(t)}function ry(t,n,e){if(!Symbol.asyncIterator)throw new TypeError("Symbol.asyncIterator is not defined.");var r=e.apply(t,n||[]),i,o=[];return i=Object.create((typeof AsyncIterator=="function"?AsyncIterator:Object).prototype),s("next"),s("throw"),s("return",a),i[Symbol.asyncIterator]=function(){return this},i;function a(m){return function(g){return Promise.resolve(g).then(m,u)}}function s(m,g){r[m]&&(i[m]=function(C){return new Promise(function(E,Y){o.push([m,C,E,Y])>1||l(m,C)})},g&&(i[m]=g(i[m])))}function l(m,g){try{c(r[m](g))}catch(C){p(o[0][3],C)}}function c(m){m.value instanceof Mi?Promise.resolve(m.value.v).then(d,u):p(o[0][2],m)}function d(m){l("next",m)}function u(m){l("throw",m)}function p(m,g){m(g),o.shift(),o.length&&l(o[0][0],o[0][1])}}function iy(t){if(!Symbol.asyncIterator)throw new TypeError("Symbol.asyncIterator is not defined.");var n=t[Symbol.asyncIterator],e;return n?n.call(t):(t=typeof ty=="function"?ty(t):t[Symbol.iterator](),e={},r("next"),r("throw"),r("return"),e[Symbol.asyncIterator]=function(){return this},e);function r(o){e[o]=t[o]&&function(a){return new Promise(function(s,l){a=t[o](a),i(s,l,a.done,a.value)})}}function i(o,a,s,l){Promise.resolve(l).then(function(c){o({value:c,done:s})},a)}}var Cc=(t=>t&&typeof t.length=="number"&&typeof t!="function");function wc(t){return de(t?.then)}function Sc(t){return de(t[Ro])}function Ec(t){return Symbol.asyncIterator&&de(t?.[Symbol.asyncIterator])}function Dc(t){return new TypeError(`You provided ${t!==null&&typeof t=="object"?"an invalid object":`'${t}'`} where a stream was expected. You can provide an Observable, Promise, ReadableStream, Array, AsyncIterable, or Iterable.`)}function oI(){return typeof Symbol!="function"||!Symbol.iterator?"@@iterator":Symbol.iterator}var Ic=oI();function Mc(t){return de(t?.[Ic])}function kc(t){return ry(this,arguments,function*(){let e=t.getReader();try{for(;;){let{value:r,done:i}=yield Mi(e.read());if(i)return yield Mi(void 0);yield yield Mi(r)}}finally{e.releaseLock()}})}function Nc(t){return de(t?.getReader)}function Fe(t){if(t instanceof ne)return t;if(t!=null){if(Sc(t))return aI(t);if(Cc(t))return sI(t);if(wc(t))return lI(t);if(Ec(t))return oy(t);if(Mc(t))return cI(t);if(Nc(t))return dI(t)}throw Dc(t)}function aI(t){return new ne(n=>{let e=t[Ro]();if(de(e.subscribe))return e.subscribe(n);throw new TypeError("Provided object does not correctly implement Symbol.observable")})}function sI(t){return new ne(n=>{for(let e=0;e<t.length&&!n.closed;e++)n.next(t[e]);n.complete()})}function lI(t){return new ne(n=>{t.then(e=>{n.closed||(n.next(e),n.complete())},e=>n.error(e)).then(null,fc)})}function cI(t){return new ne(n=>{for(let e of t)if(n.next(e),n.closed)return;n.complete()})}function oy(t){return new ne(n=>{uI(t,n).catch(e=>n.error(e))})}function dI(t){return oy(kc(t))}function uI(t,n){var e,r,i,o;return ny(this,void 0,void 0,function*(){try{for(e=iy(t);r=yield e.next(),!r.done;){let a=r.value;if(n.next(a),n.closed)return}}catch(a){i={error:a}}finally{try{r&&!r.done&&(o=e.return)&&(yield o.call(e))}finally{if(i)throw i.error}}n.complete()})}function $t(t,n,e,r=0,i=!1){let o=n.schedule(function(){e(),i?t.add(this.schedule(null,r)):this.unsubscribe()},r);if(t.add(o),!i)return o}function Tc(t,n=0){return ue((e,r)=>{e.subscribe(me(r,i=>$t(r,t,()=>r.next(i),n),()=>$t(r,t,()=>r.complete(),n),i=>$t(r,t,()=>r.error(i),n)))})}function Ac(t,n=0){return ue((e,r)=>{r.add(t.schedule(()=>e.subscribe(r),n))})}function ay(t,n){return Fe(t).pipe(Ac(n),Tc(n))}function sy(t,n){return Fe(t).pipe(Ac(n),Tc(n))}function ly(t,n){return new ne(e=>{let r=0;return n.schedule(function(){r===t.length?e.complete():(e.next(t[r++]),e.closed||this.schedule())})})}function cy(t,n){return new ne(e=>{let r;return $t(e,n,()=>{r=t[Ic](),$t(e,n,()=>{let i,o;try{({value:i,done:o}=r.next())}catch(a){e.error(a);return}o?e.complete():e.next(i)},0,!0)}),()=>de(r?.return)&&r.return()})}function Rc(t,n){if(!t)throw new Error("Iterable cannot be null");return new ne(e=>{$t(e,n,()=>{let r=t[Symbol.asyncIterator]();$t(e,n,()=>{r.next().then(i=>{i.done?e.complete():e.next(i.value)})},0,!0)})})}function dy(t,n){return Rc(kc(t),n)}function uy(t,n){if(t!=null){if(Sc(t))return ay(t,n);if(Cc(t))return ly(t,n);if(wc(t))return sy(t,n);if(Ec(t))return Rc(t,n);if(Mc(t))return cy(t,n);if(Nc(t))return dy(t,n)}throw Dc(t)}function He(t,n){return n?uy(t,n):Fe(t)}function G(...t){let n=Wn(t);return He(t,n)}function Qa(t,n){let e=de(t)?t:()=>t,r=i=>i.error(e());return new ne(n?i=>n.schedule(r,0,i):r)}function Ja(t){return!!t&&(t instanceof ne||de(t.lift)&&de(t.subscribe))}var ki=No(t=>function(){t(this),this.name="EmptyError",this.message="no elements in sequence"});function fy(t){return t instanceof Date&&!isNaN(t)}function ce(t,n){return ue((e,r)=>{let i=0;e.subscribe(me(r,o=>{r.next(t.call(n,o,i++))}))})}var{isArray:fI}=Array;function mI(t,n){return fI(n)?t(...n):t(n)}function Oc(t){return ce(n=>mI(t,n))}var{isArray:pI}=Array,{getPrototypeOf:hI,prototype:gI,keys:bI}=Object;function Fc(t){if(t.length===1){let n=t[0];if(pI(n))return{args:n,keys:null};if(vI(n)){let e=bI(n);return{args:e.map(r=>n[r]),keys:e}}}return{args:t,keys:null}}function vI(t){return t&&typeof t=="object"&&hI(t)===gI}function Pc(t,n){return t.reduce((e,r,i)=>(e[r]=n[i],e),{})}function Sm(...t){let n=Wn(t),e=xc(t),{args:r,keys:i}=Fc(t);if(r.length===0)return He([],n);let o=new ne(yI(r,n,i?a=>Pc(i,a):en));return e?o.pipe(Oc(e)):o}function yI(t,n,e=en){return r=>{my(n,()=>{let{length:i}=t,o=new Array(i),a=i,s=i;for(let l=0;l<i;l++)my(n,()=>{let c=He(t[l],n),d=!1;c.subscribe(me(r,u=>{o[l]=u,d||(d=!0,s--),s||r.next(e(o.slice()))},()=>{--a||r.complete()}))},r)},r)}}function my(t,n,e){t?$t(e,t,n):n()}function py(t,n,e,r,i,o,a,s){let l=[],c=0,d=0,u=!1,p=()=>{u&&!l.length&&!c&&n.complete()},m=C=>c<r?g(C):l.push(C),g=C=>{o&&n.next(C),c++;let E=!1;Fe(e(C,d++)).subscribe(me(n,Y=>{i?.(Y),o?m(Y):n.next(Y)},()=>{E=!0},void 0,()=>{if(E)try{for(c--;l.length&&c<r;){let Y=l.shift();a?$t(n,a,()=>g(Y)):g(Y)}p()}catch(Y){n.error(Y)}}))};return t.subscribe(me(n,m,()=>{u=!0,p()})),()=>{s?.()}}function kt(t,n,e=1/0){return de(n)?kt((r,i)=>ce((o,a)=>n(r,o,i,a))(Fe(t(r,i))),e):(typeof n=="number"&&(e=n),ue((r,i)=>py(r,i,t,e)))}function qr(t=1/0){return kt(en,t)}function hy(){return qr(1)}function Fo(...t){return hy()(He(t,Wn(t)))}function Ni(t){return new ne(n=>{Fe(t()).subscribe(n)})}function es(...t){let n=xc(t),{args:e,keys:r}=Fc(t),i=new ne(o=>{let{length:a}=e;if(!a){o.complete();return}let s=new Array(a),l=a,c=a;for(let d=0;d<a;d++){let u=!1;Fe(e[d]).subscribe(me(o,p=>{u||(u=!0,c--),s[d]=p},()=>l--,void 0,()=>{(!l||!u)&&(c||o.next(r?Pc(r,s):s),o.complete())}))}});return n?i.pipe(Oc(n)):i}function gy(t=0,n,e=Jv){let r=-1;return n!=null&&(_c(n)?e=n:r=n),new ne(i=>{let o=fy(t)?+t-e.now():t;o<0&&(o=0);let a=0;return e.schedule(function(){i.closed||(i.next(a++),0<=r?this.schedule(void 0,r):i.complete())},o)})}function fr(...t){let n=Wn(t),e=ey(t,1/0),r=t;return r.length?r.length===1?Fe(r[0]):qr(e)(He(r,n)):Ge}function we(t,n){return ue((e,r)=>{let i=0;e.subscribe(me(r,o=>t.call(n,o,i++)&&r.next(o)))})}function by(t){return ue((n,e)=>{let r=!1,i=null,o=null,a=!1,s=()=>{if(o?.unsubscribe(),o=null,r){r=!1;let c=i;i=null,e.next(c)}a&&e.complete()},l=()=>{o=null,a&&e.complete()};n.subscribe(me(e,c=>{r=!0,i=c,o||Fe(t(c)).subscribe(o=me(e,s,l))},()=>{a=!0,(!r||!o||o.closed)&&e.complete()}))})}function Lc(t,n=Xa){return by(()=>gy(t,n))}function mr(t){return ue((n,e)=>{let r=null,i=!1,o;r=n.subscribe(me(e,void 0,void 0,a=>{o=Fe(t(a,mr(t)(n))),r?(r.unsubscribe(),r=null,o.subscribe(e)):i=!0})),i&&(r.unsubscribe(),r=null,o.subscribe(e))})}function Ti(t,n){return de(n)?kt(t,n,1):kt(t,1)}function Em(t,n=Xa){return ue((e,r)=>{let i=null,o=null,a=null,s=()=>{if(i){i.unsubscribe(),i=null;let c=o;o=null,r.next(c)}};function l(){let c=a+t,d=n.now();if(d<c){i=this.schedule(void 0,c-d),r.add(i);return}s()}e.subscribe(me(r,c=>{o=c,a=n.now(),i||(i=n.schedule(l,t),r.add(i))},()=>{s(),r.complete()},void 0,()=>{o=i=null}))})}function vy(t){return ue((n,e)=>{let r=!1;n.subscribe(me(e,i=>{r=!0,e.next(i)},()=>{r||e.next(t),e.complete()}))})}function Wt(t){return t<=0?()=>Ge:ue((n,e)=>{let r=0;n.subscribe(me(e,i=>{++r<=t&&(e.next(i),t<=r&&e.complete())}))})}function Vc(t,n=en){return t=t??_I,ue((e,r)=>{let i,o=!0;e.subscribe(me(r,a=>{let s=n(a);(o||!t(i,s))&&(o=!1,i=s,r.next(a))}))})}function _I(t,n){return t===n}function yy(t=xI){return ue((n,e)=>{let r=!1;n.subscribe(me(e,i=>{r=!0,e.next(i)},()=>r?e.complete():e.error(t())))})}function xI(){return new ki}function Ai(t){return ue((n,e)=>{try{n.subscribe(e)}finally{e.add(t)}})}function pr(t,n){let e=arguments.length>=2;return r=>r.pipe(t?we((i,o)=>t(i,o,r)):en,Wt(1),e?vy(n):yy(()=>new ki))}function jc(t){return t<=0?()=>Ge:ue((n,e)=>{let r=[];n.subscribe(me(e,i=>{r.push(i),t<r.length&&r.shift()},()=>{for(let i of r)e.next(i);e.complete()},void 0,()=>{r=null}))})}function Bc(){return ue((t,n)=>{let e,r=!1;t.subscribe(me(n,i=>{let o=e;e=i,r&&n.next([o,i]),r=!0}))})}function ts(t={}){let{connector:n=()=>new D,resetOnError:e=!0,resetOnComplete:r=!0,resetOnRefCountZero:i=!0}=t;return o=>{let a,s,l,c=0,d=!1,u=!1,p=()=>{s?.unsubscribe(),s=void 0},m=()=>{p(),a=l=void 0,d=u=!1},g=()=>{let C=a;m(),C?.unsubscribe()};return ue((C,E)=>{c++,!u&&!d&&p();let Y=l=l??n();E.add(()=>{c--,c===0&&!u&&!d&&(s=Dm(g,i))}),Y.subscribe(E),!a&&c>0&&(a=new ur({next:oe=>Y.next(oe),error:oe=>{u=!0,p(),s=Dm(m,e,oe),Y.error(oe)},complete:()=>{d=!0,p(),s=Dm(m,r),Y.complete()}}),Fe(C).subscribe(a))})(o)}}function Dm(t,n,...e){if(n===!0){t();return}if(n===!1)return;let r=new ur({next:()=>{r.unsubscribe(),t()}});return Fe(n(...e)).subscribe(r)}function Uc(t,n,e){let r,i=!1;return t&&typeof t=="object"?{bufferSize:r=1/0,windowTime:n=1/0,refCount:i=!1,scheduler:e}=t:r=t??1/0,ts({connector:()=>new gc(r,n,e),resetOnError:!0,resetOnComplete:!1,resetOnRefCountZero:i})}function Im(t){return we((n,e)=>t<=e)}function gn(...t){let n=Wn(t);return ue((e,r)=>{(n?Fo(t,e,n):Fo(t,e)).subscribe(r)})}function xt(t,n){return ue((e,r)=>{let i=null,o=0,a=!1,s=()=>a&&!i&&r.complete();e.subscribe(me(r,l=>{i?.unsubscribe();let c=0,d=o++;Fe(t(l,d)).subscribe(i=me(r,u=>r.next(n?n(l,u,d,c++):u),()=>{i=null,s()}))},()=>{a=!0,s()}))})}function pt(t){return ue((n,e)=>{Fe(t).subscribe(me(e,()=>e.complete(),Ya)),!e.closed&&n.subscribe(e)})}function Mm(t,n=!1){return ue((e,r)=>{let i=0;e.subscribe(me(r,o=>{let a=t(o,i++);(a||n)&&r.next(o),!a&&r.complete()}))})}function ht(t,n,e){let r=de(t)||n||e?{next:t,error:n,complete:e}:t;return r?ue((i,o)=>{var a;(a=r.subscribe)===null||a===void 0||a.call(r);let s=!0;i.subscribe(me(o,l=>{var c;(c=r.next)===null||c===void 0||c.call(r,l),o.next(l)},()=>{var l;s=!1,(l=r.complete)===null||l===void 0||l.call(r),o.complete()},l=>{var c;s=!1,(c=r.error)===null||c===void 0||c.call(r,l),o.error(l)},()=>{var l,c;s&&((l=r.unsubscribe)===null||l===void 0||l.call(r)),(c=r.finalize)===null||c===void 0||c.call(r)}))}):en}var $m="https://angular.dev/best-practices/security#preventing-cross-site-scripting-xss",S=class extends Error{code;constructor(n,e){super(qn(n,e)),this.code=n}};function CI(t){return`NG0${Math.abs(t)}`}function qn(t,n){return`${CI(t)}${n?": "+n:""}`}function ke(t){for(let n in t)if(t[n]===ke)return n;throw Error("")}function Ey(t,n){for(let e in n)Object.hasOwn(n,e)&&!Object.hasOwn(t,e)&&(t[e]=n[e])}function ls(t){if(typeof t=="string")return t;if(Array.isArray(t))return`[${t.map(ls).join(", ")}]`;if(t==null)return""+t;let n=t.overriddenName||t.name;if(n)return`${n}`;let e=t.toString();if(e==null)return""+e;let r=e.indexOf(`
`);return r>=0?e.slice(0,r):e}function Yc(t,n){return t?n?`${t} ${n}`:t:n||""}var wI=ke({__forward_ref__:ke});function at(t){return t.__forward_ref__=at,t}function Ct(t){return Wm(t)?t():t}function Wm(t){return typeof t=="function"&&Object.hasOwn(t,wI)&&t.__forward_ref__===at}function re(t){return{token:t.token,providedIn:t.providedIn||null,factory:t.factory,value:void 0}}function L(t){return{providers:t.providers||[],imports:t.imports||[]}}function cs(t){return SI(t,Kc)}function Gm(t){return cs(t)!==null}function SI(t,n){return Object.hasOwn(t,n)&&t[n]||null}function EI(t){let n=t?.[Kc]??null;return n||null}function Nm(t){return t&&Object.hasOwn(t,zc)?t[zc]:null}var Kc=ke({\u0275prov:ke}),zc=ke({\u0275inj:ke}),v=class{_desc;ngMetadataName="InjectionToken";\u0275prov;constructor(n,e){this._desc=n,this.\u0275prov=void 0,typeof e=="number"?this.__NG_ELEMENT_ID__=e:e!==void 0&&(this.\u0275prov=re({token:this,providedIn:e.providedIn||"root",factory:e.factory}))}get multi(){return this}toString(){return`InjectionToken ${this._desc}`}};function qm(t){return t&&!!t.\u0275providers}var ds=ke({\u0275cmp:ke}),us=ke({\u0275dir:ke}),Ym=ke({\u0275pipe:ke}),Km=ke({\u0275mod:ke}),is=ke({\u0275fac:ke}),Vi=ke({__NG_ELEMENT_ID__:ke}),_y=ke({__NG_ENV_ID__:ke});function Dy(t){return Xc(t,"@NgModule"),t[Km]||null}function Zr(t){return Xc(t,"@Component"),t[ds]||null}function Zc(t){return Xc(t,"@Directive"),t[us]||null}function Iy(t){return Xc(t,"@Pipe"),t[Ym]||null}function Xc(t,n){if(t==null)throw new S(-919,!1)}function vr(t){return typeof t=="string"?t:t==null?"":String(t)}var My=ke({ngErrorCode:ke}),DI=ke({ngErrorMessage:ke}),II=ke({ngTokenPath:ke});function Zm(t,n){return ky("",-200,n)}function Qc(t,n){throw new S(-201,!1)}function ky(t,n,e){let r=new S(n,t);return r[My]=n,r[DI]=t,e&&(r[II]=e),r}function MI(t){return t[My]}var Tm;function Ny(){return Tm}function Vt(t){let n=Tm;return Tm=t,n}function Xm(t,n,e){let r=cs(t);if(r&&r.providedIn=="root")return r.value===void 0?r.value=r.factory():r.value;if(e&8)return null;if(n!==void 0)return n;Qc(t,"")}var bn=globalThis;var kI={},Ri=kI,NI="__NG_DI_FLAG__",Am=class{injector;constructor(n){this.injector=n}retrieve(n,e){let r=Oi(e)||0;try{return this.injector.get(n,r&8?null:Ri,r)}catch(i){if(ko(i))return i;throw i}}};function TI(t,n=0){let e=cc();if(e===void 0)throw new S(-203,!1);if(e===null)return Xm(t,void 0,n);{let r=AI(n),i=e.retrieve(t,r);if(ko(i)){if(r.optional)return null;throw i}return i}}function P(t,n=0){return(Ny()||TI)(Ct(t),n)}function f(t,n){return P(t,Oi(n))}function Oi(t){return typeof t>"u"||typeof t=="number"?t:0|(t.optional&&8)|(t.host&&1)|(t.self&&2)|(t.skipSelf&&4)}function AI(t){return{optional:!!(t&8),host:!!(t&1),self:!!(t&2),skipSelf:!!(t&4)}}function Rm(t){let n=[];for(let e=0;e<t.length;e++){let r=Ct(t[e]);if(Array.isArray(r)){if(r.length===0)throw new S(900,!1);let i,o=0;for(let a=0;a<r.length;a++){let s=r[a],l=RI(s);typeof l=="number"?l===-1?i=s.token:o|=l:i=s}n.push(P(i,o))}else n.push(P(r))}return n}function RI(t){return t[NI]}function Kr(t,n){let e=Object.hasOwn(t,is);return e?t[is]:null}function Ty(t,n,e){if(t.length!==n.length)return!1;for(let r=0;r<t.length;r++){let i=t[r],o=n[r];if(e&&(i=e(i),o=e(o)),o!==i)return!1}return!0}function Ay(t){return t.flat(Number.POSITIVE_INFINITY)}function Jc(t,n){t.forEach(e=>Array.isArray(e)?Jc(e,n):n(e))}function Qm(t,n,e){n>=t.length?t.push(e):t.splice(n,0,e)}function fs(t,n){return n>=t.length-1?t.pop():t.splice(n,1)[0]}function Ry(t,n){let e=[];for(let r=0;r<t;r++)e.push(n);return e}function Oy(t,n,e,r){let i=t.length;if(i==n)t.push(e,r);else if(i===1)t.push(r,t[0]),t[0]=e;else{for(i--,t.push(t[i-1],t[i]);i>n;){let o=i-2;t[i]=t[o],i--}t[n]=e,t[n+1]=r}}function ed(t,n,e){let r=Vo(t,n);return r>=0?t[r|1]=e:(r=~r,Oy(t,r,n,e)),r}function td(t,n){let e=Vo(t,n);if(e>=0)return t[e|1]}function Vo(t,n){return OI(t,n,1)}function OI(t,n,e){let r=0,i=t.length>>e;for(;i!==r;){let o=r+(i-r>>1),a=t[o<<e];if(n===a)return o<<e;a>n?i=o:r=o+1}return~(i<<e)}var Xr={},Nt=[],jo=new v(""),Jm=new v("",-1),ep=new v(""),Lo=class{get(n,e=Ri){if(e===Ri){let i=ky("",-201);throw i.name="\u0275NotFound",i}return e}};function yr(t){return{\u0275providers:t}}function Fy(...t){return{\u0275providers:tp(!0,t),\u0275fromNgModule:!0}}function tp(t,...n){let e=[],r=new Set,i,o=a=>{e.push(a)};return Jc(n,a=>{let s=a;$c(s,o,[],r)&&(i||=[],i.push(s))}),i!==void 0&&Py(i,o),e}function Py(t,n){for(let e=0;e<t.length;e++){let{ngModule:r,providers:i}=t[e];np(i,o=>{n(o,r)})}}function $c(t,n,e,r){if(t=Ct(t),!t)return!1;let i=null,o=Nm(t),a=!o&&Zr(t);if(!o&&!a){let l=t.ngModule;if(o=Nm(l),o)i=l;else return!1}else{if(a&&!a.standalone)return!1;i=t}let s=r.has(i);if(a){if(s)return!1;if(r.add(i),a.dependencies){let l=typeof a.dependencies=="function"?a.dependencies():a.dependencies;for(let c of l)$c(c,n,e,r)}}else if(o){if(o.imports!=null&&!s){r.add(i);let c;Jc(o.imports,d=>{$c(d,n,e,r)&&(c||=[],c.push(d))}),c!==void 0&&Py(c,n)}if(!s){let c=Kr(i)||(()=>new i);n({provide:i,useFactory:c,deps:Nt},i),n({provide:ep,useValue:i,multi:!0},i),n({provide:jo,useValue:()=>P(i),multi:!0},i)}let l=o.providers;if(l!=null&&!s){let c=t;np(l,d=>{n(d,c)})}}else return!1;return i!==t&&t.providers!==void 0}function np(t,n){for(let e of t)qm(e)&&(e=e.\u0275providers),Array.isArray(e)?np(e,n):n(e)}var FI=ke({provide:String,useValue:ke});function Ly(t){return t!==null&&typeof t=="object"&&FI in t}function PI(t){return!!(t&&t.useExisting)}function LI(t){return!!(t&&t.useFactory)}function Fi(t){return typeof t=="function"}function Vy(t){return!!t.useClass}var ms=new v(""),Hc={},xy={},km;function Bo(){return km===void 0&&(km=new Lo),km}var Re=class{},Pi=class extends Re{parent;source;scopes;records=new Map;_ngOnDestroyHooks=new Set;_onDestroyHooks=[];get destroyed(){return this._destroyed}_destroyed=!1;injectorDefTypes;constructor(n,e,r,i){super(),this.parent=e,this.source=r,this.scopes=i,Fm(n,a=>this.processProvider(a)),this.records.set(Jm,Po(void 0,this)),i.has("environment")&&this.records.set(Re,Po(void 0,this));let o=this.records.get(ms);o!=null&&typeof o.value=="string"&&this.scopes.add(o.value),this.injectorDefTypes=new Set(this.get(ep,Nt,{self:!0}))}retrieve(n,e){let r=Oi(e)||0;try{return this.get(n,Ri,r)}catch(i){if(ko(i))return i;throw i}}destroy(){ns(this),this._destroyed=!0;let n=O(null);try{for(let r of this._ngOnDestroyHooks)r.ngOnDestroy();let e=this._onDestroyHooks;this._onDestroyHooks=[];for(let r of e)r()}finally{this.records.clear(),this._ngOnDestroyHooks.clear(),this.injectorDefTypes.clear(),O(n)}}onDestroy(n){return ns(this),this._onDestroyHooks.push(n),()=>this.removeOnDestroy(n)}runInContext(n){ns(this);let e=$n(this),r=Vt(void 0),i;try{return n()}finally{$n(e),Vt(r)}}get(n,e=Ri,r){if(ns(this),Object.hasOwn(n,_y))return n[_y](this);let i=Oi(r),o,a=$n(this),s=Vt(void 0);try{if(!(i&4)){let c=this.records.get(n);if(c===void 0){let d=HI(n)&&cs(n);d&&this.injectableDefInScope(d)?c=Po(Om(n),Hc):c=null,this.records.set(n,c)}if(c!=null)return this.hydrate(n,c,i)}let l=i&2?Bo():this.parent;return e=i&8&&e===Ri?null:e,l.get(n,e)}catch(l){let c=MI(l);throw c===-200||c===-201?new S(c,null):l}finally{Vt(s),$n(a)}}resolveInjectorInitializers(){let n=O(null),e=$n(this),r=Vt(void 0),i;try{let o=this.get(jo,Nt,{self:!0});for(let a of o)a()}finally{$n(e),Vt(r),O(n)}}toString(){return"R3Injector[...]"}processProvider(n){n=Ct(n);let e=Fi(n)?n:Ct(n&&n.provide),r=jI(n);if(!Fi(n)&&n.multi===!0){let i=this.records.get(e);i||(i=Po(void 0,Hc,!0),i.factory=()=>Rm(i.multi),this.records.set(e,i)),e=n,i.multi.push(n)}this.records.set(e,r)}hydrate(n,e,r){let i=O(null);try{if(e.value===xy)throw Zm("");return e.value===Hc&&(e.value=xy,e.value=e.factory(void 0,r)),typeof e.value=="object"&&e.value&&UI(e.value)&&this._ngOnDestroyHooks.add(e.value),e.value}finally{O(i)}}injectableDefInScope(n){if(!n.providedIn)return!1;let e=Ct(n.providedIn);return typeof e=="string"?e==="any"||this.scopes.has(e):this.injectorDefTypes.has(e)}removeOnDestroy(n){let e=this._onDestroyHooks.indexOf(n);e!==-1&&this._onDestroyHooks.splice(e,1)}};function Om(t){let n=cs(t),e=n!==null?n.factory:Kr(t);if(e!==null)return e;if(t instanceof v)throw new S(-204,!1);if(t instanceof Function)return VI(t);throw new S(-204,!1)}function VI(t){if(t.length>0)throw new S(-204,!1);let e=EI(t);return e!==null?()=>e.factory(t):()=>new t}function jI(t){if(Ly(t))return Po(void 0,t.useValue);{let n=rp(t);return Po(n,Hc)}}function rp(t,n,e){let r;if(Fi(t)){let i=Ct(t);return Kr(i)||Om(i)}else if(Ly(t))r=()=>Ct(t.useValue);else if(LI(t))r=()=>t.useFactory(...Rm(t.deps||[]));else if(PI(t))r=(i,o)=>P(Ct(t.useExisting),o!==void 0&&o&8?8:void 0);else{let i=Ct(t&&(t.useClass||t.provide));if(BI(t))r=()=>new i(...Rm(t.deps));else return Kr(i)||Om(i)}return r}function ns(t){if(t.destroyed)throw new S(-205,!1)}function Po(t,n,e=!1){return{factory:t,value:n,multi:e?[]:void 0}}function BI(t){return!!t.deps}function UI(t){return t!==null&&typeof t=="object"&&typeof t.ngOnDestroy=="function"}function HI(t){return typeof t=="function"||typeof t=="object"&&t.ngMetadataName==="InjectionToken"}function Fm(t,n){for(let e of t)Array.isArray(e)?Fm(e,n):e&&qm(e)?Fm(e.\u0275providers,n):n(e)}function ut(t,n){let e;t instanceof Pi?(ns(t),e=t):e=new Am(t);let r,i=$n(e),o=Vt(void 0);try{return n()}finally{$n(i),Vt(o)}}function jy(){return Ny()!==void 0||cc()!=null}var An=0,H=1,Q=2,it=3,vn=4,wt=5,ji=6,Uo=7,Xe=8,_r=9,Rn=10,Pe=11,Ho=12,ip=13,Qr=14,Tt=15,Jr=16,Bi=17,Yn=18,ps=19,op=20,hr=21,nd=22,gr=23,tn=24,Ui=25,By=26,zo=27,ze=28,Uy=1,ap=6,Hi=7,hs=8,zi=9,Qe=10;function xr(t){return Array.isArray(t)&&typeof t[Uy]=="object"}function yn(t){return Array.isArray(t)&&t[Uy]===!0}function sp(t){return(t.flags&4)!==0}function Cr(t){return t.componentOffset>-1}function $o(t){return(t.flags&1)===1}function Kn(t){return!!t.template}function Wo(t){return(t[Q]&512)!==0}function $i(t){return(t[Q]&256)===256}var Se=(function(t){return t[t.NONE=0]="NONE",t[t.HTML=1]="HTML",t[t.STYLE=2]="STYLE",t[t.SCRIPT=3]="SCRIPT",t[t.URL=4]="URL",t[t.RESOURCE_URL=5]="RESOURCE_URL",t[t.ATTRIBUTE_NO_BINDING=6]="ATTRIBUTE_NO_BINDING",t})(Se||{}),rs,Li="svg",rd="math",Pm="",Cy="*",Lm=()=>Object.create(null);function zI(){return rs||(rs=Lm(),Yr(Se.HTML,void 0,[["iframe",["srcdoc"]],["*",["innerHTML","outerHTML"]]]),Yr(Se.STYLE,void 0,[["*",["style"]]]),Yr(Se.URL,void 0,[["*",["formAction"]],["area",["href"]],["a",["href","xlink:href"]],["form",["action"]]]),Yr(Se.URL,rd,[["*",["href","xlink:href"]]]),Yr(Se.RESOURCE_URL,void 0,[["base",["href"]],["embed",["src"]],["frame",["src"]],["iframe",["src"]],["link",["href"]],["object",["codebase","data"]]]),Yr(Se.URL,Li,[["a",["href","xlink:href"]]]),Yr(Se.ATTRIBUTE_NO_BINDING,Li,[["animate",["attributeName","values","to","from"]],["set",["to","attributeName"]],["animateMotion",["attributeName"]],["animateTransform",["attributeName"]]]),Yr(Se.ATTRIBUTE_NO_BINDING,void 0,[["unknown",["attributeName","values","to","from","sandbox","allow","allowFullscreen","referrerPolicy","csp","fetchPriority","credentialless"]],["iframe",["sandbox","allow","allowFullscreen","referrerPolicy","csp","fetchPriority","credentialless"]]]),rs)}function Yr(t,n,e){let r=n??Pm;for(let[i,o]of e){let a=i.toLowerCase();for(let s of o){let l=s.toLowerCase(),c=rs[l]??=Lm(),d=c[r]??=Lm();d[a]=t}}}function Hy(t,n,e){let i=zI()[n.toLowerCase()];if(!i)return Se.NONE;let o=t.toLowerCase(),a;if(e){let s=i[e];s&&(a=s[o]??s[Cy])}if(a===void 0){let s=i[Pm];s&&(a=s[o]??s[Cy])}if(a===void 0&&(!e||e===Pm)){let s=i[Li];s&&(a=s[o])}return a??Se.NONE}function St(t){for(;Array.isArray(t);)t=t[An];return t}function lp(t,n){return St(n[t])}function nn(t,n){return St(n[t.index])}function id(t,n){return t.data[n]}function od(t,n){return t[n]}function cp(t,n,e,r){e>=t.data.length&&(t.data[e]=null,t.blueprint[e]=null),n[e]=r}function _n(t,n){let e=n[t];return xr(e)?e:e[An]}function zy(t){return(t[Q]&4)===4}function ad(t){return(t[Q]&128)===128}function $y(t){return yn(t[it])}function xn(t,n){return n==null?null:t[n]}function dp(t){t[Bi]=0}function up(t){t[Q]&1024||(t[Q]|=1024,ad(t)&&Wi(t))}function Wy(t,n){for(;t>0;)n=n[Qr],t--;return n}function gs(t){return!!(t[Q]&9216||t[tn]?.dirty)}function sd(t){t[Rn].changeDetectionScheduler?.notify(8),t[Q]&64&&(t[Q]|=1024),gs(t)&&Wi(t)}function Wi(t){t[Rn].changeDetectionScheduler?.notify(0);let n=br(t);for(;n!==null&&!(n[Q]&8192||(n[Q]|=8192,!ad(n)));)n=br(n)}function ld(t,n){if($i(t))throw new S(911,!1);t[hr]===null&&(t[hr]=[]),t[hr].push(n)}function Gy(t,n){if(t[hr]===null)return;let e=t[hr].indexOf(n);e!==-1&&t[hr].splice(e,1)}function br(t){let n=t[it];return yn(n)?n[it]:n}function fp(t){return t[Uo]??=[]}function mp(t){return t.cleanup??=[]}function qy(t,n,e,r){let i=fp(n);i.push(e),t.firstCreatePass&&mp(t).push(r,i.length-1)}var fe={lFrame:i_(null),bindingsEnabled:!0,skipHydrationRootTNode:null};var Vm=!1;function Yy(){return fe.lFrame.elementDepthCount}function Ky(){fe.lFrame.elementDepthCount++}function pp(){fe.lFrame.elementDepthCount--}function cd(){return fe.bindingsEnabled}function hp(){return fe.skipHydrationRootTNode!==null}function gp(t){return fe.skipHydrationRootTNode===t}function bp(){fe.skipHydrationRootTNode=null}function $(){return fe.lFrame.lView}function je(){return fe.lFrame.tView}function qe(t){return fe.lFrame.contextLView=t,t[Xe]}function Ye(t){return fe.lFrame.contextLView=null,t}function ft(){let t=vp();for(;t!==null&&t.type===64;)t=t.parent;return t}function vp(){return fe.lFrame.currentTNode}function Zy(){let t=fe.lFrame,n=t.currentTNode;return t.isParent?n:n.parent}function Go(t,n){let e=fe.lFrame;e.currentTNode=t,e.isParent=n}function yp(){return fe.lFrame.isParent}function _p(){fe.lFrame.isParent=!1}function Xy(){return fe.lFrame.contextLView}function xp(){return Vm}function os(t){let n=Vm;return Vm=t,n}function Cp(){let t=fe.lFrame,n=t.bindingRootIndex;return n===-1&&(n=t.bindingRootIndex=t.tView.bindingStartIndex),n}function wp(){return fe.lFrame.bindingIndex}function Qy(t){return fe.lFrame.bindingIndex=t}function ei(){return fe.lFrame.bindingIndex++}function bs(t){let n=fe.lFrame,e=n.bindingIndex;return n.bindingIndex=n.bindingIndex+t,e}function Jy(){return fe.lFrame.inI18n}function e_(t,n){let e=fe.lFrame;e.bindingIndex=e.bindingRootIndex=t,dd(n)}function t_(){return fe.lFrame.currentDirectiveIndex}function dd(t){fe.lFrame.currentDirectiveIndex=t}function n_(t){let n=fe.lFrame.currentDirectiveIndex;return n===-1?null:t[n]}function ud(){return fe.lFrame.currentQueryIndex}function vs(t){fe.lFrame.currentQueryIndex=t}function $I(t){let n=t[H];return n.type===2?n.declTNode:n.type===1?t[wt]:null}function Sp(t,n,e){if(e&4){let i=n,o=t;for(;i=i.parent,i===null&&!(e&1);)if(i=$I(o),i===null||(o=o[Qr],i.type&10))break;if(i===null)return!1;n=i,t=o}let r=fe.lFrame=r_();return r.currentTNode=n,r.lView=t,!0}function fd(t){let n=r_(),e=t[H];fe.lFrame=n,n.currentTNode=e.firstChild,n.lView=t,n.tView=e,n.contextLView=t,n.bindingIndex=e.bindingStartIndex,n.inI18n=!1}function r_(){let t=fe.lFrame,n=t===null?null:t.child;return n===null?i_(t):n}function i_(t){let n={currentTNode:null,isParent:!0,lView:null,tView:null,selectedIndex:-1,contextLView:null,elementDepthCount:0,currentNamespace:null,currentDirectiveIndex:-1,bindingRootIndex:-1,bindingIndex:-1,currentQueryIndex:0,parent:t,child:null,inI18n:!1};return t!==null&&(t.child=n),n}function o_(){let t=fe.lFrame;return fe.lFrame=t.parent,t.currentTNode=null,t.lView=null,t}var Ep=o_;function md(){let t=o_();t.isParent=!0,t.tView=null,t.selectedIndex=-1,t.contextLView=null,t.elementDepthCount=0,t.currentDirectiveIndex=-1,t.currentNamespace=null,t.bindingRootIndex=-1,t.bindingIndex=-1,t.currentQueryIndex=0}function a_(t){return(fe.lFrame.contextLView=Wy(t,fe.lFrame.contextLView))[Xe]}function Cn(){return fe.lFrame.selectedIndex}function ti(t){fe.lFrame.selectedIndex=t}function Gi(){let t=fe.lFrame;return id(t.tView,t.selectedIndex)}function ni(){fe.lFrame.currentNamespace=Li}function pd(){WI()}function WI(){fe.lFrame.currentNamespace=null}function Dp(){return fe.lFrame.currentNamespace}var s_=!0;function hd(){return s_}function ys(t){s_=t}function jm(t,n=null,e=null,r){let i=Ip(t,n,e,r);return i.resolveInjectorInitializers(),i}function Ip(t,n=null,e=null,r,i=new Set){let o=[e||Nt,Fy(t)],a;return new Pi(o,n||Bo(),a||null,i)}var pe=class t{static THROW_IF_NOT_FOUND=Ri;static NULL=new Lo;static create(n,e){if(Array.isArray(n))return jm({name:""},e,n,"");{let r=n.name??"";return jm({name:r},n.parent,n.providers,r)}}static \u0275prov=re({token:t,providedIn:"any",factory:()=>P(Jm)});static __NG_ELEMENT_ID__=-1},K=new v(""),dt=class{static __NG_ELEMENT_ID__=GI;static __NG_ENV_ID__=n=>n},Wc=class extends dt{_lView;constructor(n){super(),this._lView=n}get destroyed(){return $i(this._lView)}onDestroy(n){let e=this._lView;return ld(e,n),()=>Gy(e,n)}};function GI(){return new Wc($())}var l_=!1,c_=new v(""),wr=(()=>{class t{taskId=0;pendingTasks=new Set;destroyed=!1;pendingTask=new rt(!1);debugTaskTracker=f(c_,{optional:!0});get hasPendingTasks(){return this.destroyed?!1:this.pendingTask.value}get hasPendingTasksObservable(){return this.destroyed?new ne(e=>{e.next(!1),e.complete()}):this.pendingTask}add(){!this.hasPendingTasks&&!this.destroyed&&this.pendingTask.next(!0);let e=this.taskId++;return this.pendingTasks.add(e),this.debugTaskTracker?.add(e),e}has(e){return this.pendingTasks.has(e)}remove(e){this.pendingTasks.delete(e),this.debugTaskTracker?.remove(e),this.pendingTasks.size===0&&this.hasPendingTasks&&this.pendingTask.next(!1)}ngOnDestroy(){this.pendingTasks.clear(),this.hasPendingTasks&&this.pendingTask.next(!1),this.destroyed=!0,this.pendingTask.unsubscribe()}static \u0275prov=re({token:t,providedIn:"root",factory:()=>new t})}return t})(),Bm=class extends D{__isAsync;destroyRef=void 0;pendingTasks=void 0;constructor(n=!1){super(),this.__isAsync=n,jy()&&(this.destroyRef=f(dt,{optional:!0})??void 0,this.pendingTasks=f(wr,{optional:!0})??void 0)}emit(n){let e=O(null);try{super.next(n)}finally{O(e)}}subscribe(n,e,r){let i=n,o=e||(()=>null),a=r;if(n&&typeof n=="object"){let l=n;i=l.next?.bind(l),o=l.error?.bind(l),a=l.complete?.bind(l)}this.__isAsync&&(o=this.wrapInTimeout(o),i&&(i=this.wrapInTimeout(i)),a&&(a=this.wrapInTimeout(a)));let s=super.subscribe({next:i,error:o,complete:a});return n instanceof be&&n.add(s),s}wrapInTimeout(n){return e=>{let r=this.pendingTasks?.add();setTimeout(()=>{try{n(e)}finally{r!==void 0&&this.pendingTasks?.remove(r)}})}}},F=Bm;function Gc(...t){}function Mp(t){let n,e;function r(){t=Gc;try{e!==void 0&&typeof cancelAnimationFrame=="function"&&cancelAnimationFrame(e),n!==void 0&&clearTimeout(n)}catch{}}return n=setTimeout(()=>{t(),r()}),typeof requestAnimationFrame=="function"&&(e=requestAnimationFrame(()=>{t(),r()})),()=>r()}function d_(t){return queueMicrotask(()=>t()),()=>{t=Gc}}var kp="isAngularZone",as=kp+"_ID",qI=0,A=class t{hasPendingMacrotasks=!1;hasPendingMicrotasks=!1;isStable=!0;onUnstable=new F(!1);onMicrotaskEmpty=new F(!1);onStable=new F(!1);onError=new F(!1);constructor(n){let{enableLongStackTrace:e=!1,shouldCoalesceEventChangeDetection:r=!1,shouldCoalesceRunChangeDetection:i=!1,scheduleInRootZone:o=l_}=n;if(typeof Zone>"u")throw new S(908,!1);Zone.assertZonePatched();let a=this;a._nesting=0,a._outer=a._inner=Zone.current,Zone.TaskTrackingZoneSpec&&(a._inner=a._inner.fork(new Zone.TaskTrackingZoneSpec)),e&&Zone.longStackTraceZoneSpec&&(a._inner=a._inner.fork(Zone.longStackTraceZoneSpec)),a.shouldCoalesceEventChangeDetection=!i&&r,a.shouldCoalesceRunChangeDetection=i,a.callbackScheduled=!1,a.scheduleInRootZone=o,ZI(a)}static isInAngularZone(){return typeof Zone<"u"&&Zone.current.get(kp)===!0}static assertInAngularZone(){if(!t.isInAngularZone())throw new S(909,!1)}static assertNotInAngularZone(){if(t.isInAngularZone())throw new S(909,!1)}run(n,e,r){return this._inner.run(n,e,r)}runTask(n,e,r,i){let o=this._inner,a=o.scheduleEventTask("NgZoneEvent: "+i,n,YI,Gc,Gc);try{return o.runTask(a,e,r)}finally{o.cancelTask(a)}}runGuarded(n,e,r){return this._inner.runGuarded(n,e,r)}runOutsideAngular(n){return this._outer.run(n)}},YI={};function Np(t){if(t._nesting==0&&!t.hasPendingMicrotasks&&!t.isStable)try{t._nesting++,t.onMicrotaskEmpty.emit(null)}finally{if(t._nesting--,!t.hasPendingMicrotasks)try{t.runOutsideAngular(()=>t.onStable.emit(null))}finally{t.isStable=!0}}}function KI(t){if(t.isCheckStableRunning||t.callbackScheduled)return;t.callbackScheduled=!0;function n(){Mp(()=>{t.callbackScheduled=!1,Um(t),t.isCheckStableRunning=!0,Np(t),t.isCheckStableRunning=!1})}t.scheduleInRootZone?Zone.root.run(()=>{n()}):t._outer.run(()=>{n()}),Um(t)}function ZI(t){let n=()=>{KI(t)},e=qI++;t._inner=t._inner.fork({name:"angular",properties:{[kp]:!0,[as]:e,[as+e]:!0},onInvokeTask:(r,i,o,a,s,l)=>{if(XI(l))return r.invokeTask(o,a,s,l);try{return wy(t),r.invokeTask(o,a,s,l)}finally{(t.shouldCoalesceEventChangeDetection&&a.type==="eventTask"||t.shouldCoalesceRunChangeDetection)&&n(),Sy(t)}},onInvoke:(r,i,o,a,s,l,c)=>{try{return wy(t),r.invoke(o,a,s,l,c)}finally{t.shouldCoalesceRunChangeDetection&&!t.callbackScheduled&&!QI(l)&&n(),Sy(t)}},onHasTask:(r,i,o,a)=>{r.hasTask(o,a),i===o&&(a.change=="microTask"?(t._hasPendingMicrotasks=a.microTask,Um(t),Np(t)):a.change=="macroTask"&&(t.hasPendingMacrotasks=a.macroTask))},onHandleError:(r,i,o,a)=>(r.handleError(o,a),t.runOutsideAngular(()=>t.onError.emit(a)),!1)})}function Um(t){t._hasPendingMicrotasks||(t.shouldCoalesceEventChangeDetection||t.shouldCoalesceRunChangeDetection)&&t.callbackScheduled===!0?t.hasPendingMicrotasks=!0:t.hasPendingMicrotasks=!1}function wy(t){t._nesting++,t.isStable&&(t.isStable=!1,t.onUnstable.emit(null))}function Sy(t){t._nesting--,Np(t)}var ss=class{hasPendingMicrotasks=!1;hasPendingMacrotasks=!1;isStable=!0;onUnstable=new F;onMicrotaskEmpty=new F;onStable=new F;onError=new F;run(n,e,r){return n.apply(e,r)}runGuarded(n,e,r){return n.apply(e,r)}runOutsideAngular(n){return n()}runTask(n,e,r,i){return n.apply(e,r)}};function XI(t){return u_(t,"__ignore_ng_zone__")}function QI(t){return u_(t,"__scheduler_tick__")}function u_(t,n){return!Array.isArray(t)||t.length!==1?!1:t[0]?.data?.[n]===!0}var jt=class{_console=console;handleError(n){this._console.error("ERROR",n)}};function f_(t){return m_(t)?t:new Hm(t)}function m_(t){return t instanceof Error||typeof t=="object"&&t!==null&&typeof t.name=="string"&&typeof t.message=="string"}var Hm=class extends Error{constructor(n){super(String(n),{cause:n}),this.name="ErrorBoundaryWrappedError"}},rn=new v("",{factory:()=>{let t=f(A),n=f(Re),e;return r=>{t.runOutsideAngular(()=>{n.destroyed&&!e?setTimeout(()=>{throw r}):(e??=n.get(jt),e.handleError(r))})}}}),p_={provide:jo,useValue:()=>{let t=f(jt,{optional:!0})},multi:!0};function Z(t,n){let[e,r,i]=dm(t,n?.equal),o=e,a=o[Ze];return o.set=r,o.update=i,o.asReadonly=gd.bind(o),o}function gd(){let t=this[Ze];if(t.readonlyFn===void 0){let n=()=>this();n[Ze]=t,t.readonlyFn=n}return t.readonlyFn}var qi=new v("",{factory:()=>JI}),JI="ng";var bd=new v(""),Yi=new v("",{providedIn:"platform",factory:()=>"unknown"}),_s=new v(""),ri=new v("",{factory:()=>f(K).body?.querySelector("[ngCspNonce]")?.getAttribute("ngCspNonce")||null});var qo=(()=>{class t{view;node;constructor(e,r){this.view=e,this.node=r}static __NG_ELEMENT_ID__=eM}return t})();function eM(){return new qo($(),ft())}var Gn=class{},xs=new v("",{factory:()=>!0});var Tp=new v(""),vd=(()=>{class t{static \u0275prov=re({token:t,providedIn:"root",factory:()=>new zm})}return t})(),zm=class{dirtyEffectCount=0;queues=new Map;add(n){this.enqueue(n),this.schedule(n)}schedule(n){n.dirty&&this.dirtyEffectCount++}remove(n){let e=n.zone,r=this.queues.get(e);r.has(n)&&(r.delete(n),n.dirty&&this.dirtyEffectCount--)}enqueue(n){let e=n.zone;this.queues.has(e)||this.queues.set(e,new Set);let r=this.queues.get(e);r.has(n)||r.add(n)}flush(){for(;this.dirtyEffectCount>0;){let n=!1;for(let[e,r]of this.queues)e===null?n||=this.flushQueue(r):n||=e.run(()=>this.flushQueue(r));n||(this.dirtyEffectCount=0)}}flushQueue(n){let e=!1;for(let r of n)r.dirty&&(this.dirtyEffectCount--,e=!0,r.run());return e}},qc=class{[Ze];constructor(n){this[Ze]=n}destroy(){this[Ze].destroy()}};function on(t,n){let e=n?.injector??f(pe),r=n?.manualCleanup!==!0?e.get(dt):null,i,o=e.get(qo,null,{optional:!0}),a=e.get(Gn);return o!==null?(i=g_(o.view,a,t),r instanceof Wc&&r._lView===o.view&&(r=null)):i=rM(t,e.get(vd),a),i.injector=e,r!==null&&(i.onDestroyFns=[r.onDestroy(()=>i.destroy())]),new qc(i)}var h_=X(y({},um),{cleanupFns:void 0,zone:null,onDestroyFns:null,run(){let t=os(!1);try{fm(this)}finally{os(t)}},cleanup(){if(!this.cleanupFns?.length)return;let t=O(null);try{for(;this.cleanupFns.length;)this.cleanupFns.pop()()}finally{this.cleanupFns=[],O(t)}}}),tM=X(y({},h_),{consumerMarkedDirty(){this.scheduler.schedule(this),this.notifier.notify(12)},destroy(){if(Wr(this),this.onDestroyFns!==null)for(let t of this.onDestroyFns)t();this.cleanup(),this.scheduler.remove(this)}}),nM=X(y({},h_),{consumerMarkedDirty(){this.view[Q]|=8192,Wi(this.view),this.notifier.notify(13)},destroy(){if(Wr(this),this.onDestroyFns!==null)for(let t of this.onDestroyFns)t();this.cleanup(),this.view[gr]?.delete(this)}});function g_(t,n,e){let r=Object.create(nM);return r.view=t,r.zone=typeof Zone<"u"?Zone.current:null,r.notifier=n,r.userFn=e,r.fn=b_(r,e),t[gr]??=new Set,t[gr].add(r),r.consumerMarkedDirty(r),r}function rM(t,n,e){let r=Object.create(tM);return r.userFn=t,r.fn=b_(r,t),r.scheduler=n,r.notifier=e,r.zone=typeof Zone<"u"?Zone.current:null,r.scheduler.add(r),r.notifier.notify(12),r}function b_(t,n){return()=>{n(e=>(t.cleanupFns??=[]).push(e))}}function At(t){return typeof t=="function"&&t[Ze]!==void 0}function yd(t){return At(t)&&typeof t.set=="function"}var Cs=(()=>{class t{internalPendingTasks=f(wr);scheduler=f(Gn);errorHandler=f(rn);add(){let e=this.internalPendingTasks.add();return()=>{this.internalPendingTasks.has(e)&&(this.scheduler.notify(11),this.internalPendingTasks.remove(e))}}run(e){let r=this.add();try{e().catch(this.errorHandler).finally(r)}catch(i){this.errorHandler(i),r()}}static \u0275prov=re({token:t,providedIn:"root",factory:()=>new t})}return t})();var Wd=Symbol("InputSignalNode#UNSET"),ix=X(y({},Mo),{transformFn:void 0,applyValueToInputSignal(t,n){Gr(t,n)}});function Os(t){return{toString:t}.toString()}var Ce=(function(t){return t[t.TemplateCreateStart=0]="TemplateCreateStart",t[t.TemplateCreateEnd=1]="TemplateCreateEnd",t[t.TemplateUpdateStart=2]="TemplateUpdateStart",t[t.TemplateUpdateEnd=3]="TemplateUpdateEnd",t[t.LifecycleHookStart=4]="LifecycleHookStart",t[t.LifecycleHookEnd=5]="LifecycleHookEnd",t[t.OutputStart=6]="OutputStart",t[t.OutputEnd=7]="OutputEnd",t[t.BootstrapApplicationStart=8]="BootstrapApplicationStart",t[t.BootstrapApplicationEnd=9]="BootstrapApplicationEnd",t[t.BootstrapComponentStart=10]="BootstrapComponentStart",t[t.BootstrapComponentEnd=11]="BootstrapComponentEnd",t[t.ChangeDetectionStart=12]="ChangeDetectionStart",t[t.ChangeDetectionEnd=13]="ChangeDetectionEnd",t[t.ChangeDetectionSyncStart=14]="ChangeDetectionSyncStart",t[t.ChangeDetectionSyncEnd=15]="ChangeDetectionSyncEnd",t[t.AfterRenderHooksStart=16]="AfterRenderHooksStart",t[t.AfterRenderHooksEnd=17]="AfterRenderHooksEnd",t[t.ComponentStart=18]="ComponentStart",t[t.ComponentEnd=19]="ComponentEnd",t[t.DeferBlockStateStart=20]="DeferBlockStateStart",t[t.DeferBlockStateEnd=21]="DeferBlockStateEnd",t[t.DynamicComponentStart=22]="DynamicComponentStart",t[t.DynamicComponentEnd=23]="DynamicComponentEnd",t[t.HostBindingsUpdateStart=24]="HostBindingsUpdateStart",t[t.HostBindingsUpdateEnd=25]="HostBindingsUpdateEnd",t})(Ce||{}),Md=class{previousValue;currentValue;firstChange;constructor(n,e,r){this.previousValue=n,this.currentValue=e,this.firstChange=r}isFirstChange(){return this.firstChange}};function ox(t,n,e,r){n!==null?n.applyValueToInputSignal(n,r):t[e]=r}var ax=null,Le=(()=>{ax=v_;let t=()=>v_;return t.ngInherit=!0,t})();function fM(){return ax}function v_(t){return t.type.prototype.ngOnChanges&&(t.setInput=pM),mM}function mM(){let t=sx(this),n=t?.current;if(n){let e=t.previous;if(e===Xr)t.previous=n;else for(let r in n)e[r]=n[r];t.current=null,this.ngOnChanges(n)}}function pM(t,n,e,r,i){let o=this.declaredInputs[r],a=sx(t)||hM(t,{previous:Xr,current:null}),s=a.current||(a.current={}),l=a.previous,c=l[o];s[o]=new Md(c&&c.currentValue,e,l===Xr),ox(t,n,i,e)}var zp="__ngSimpleChanges__";function sx(t){return Object.hasOwn(t,zp)&&t[zp]||null}function hM(t,n){return t[zp]=n}var y_=[];var Ne=function(t,n=null,e){for(let r=0;r<y_.length;r++){let i=y_[r];i(t,n,e)}};function gM(t,n,e){let{ngOnChanges:r,ngOnInit:i,ngDoCheck:o}=n.type.prototype;if(r){let a=fM()(n);(e.preOrderHooks??=[]).push(t,a),(e.preOrderCheckHooks??=[]).push(t,a)}i&&(e.preOrderHooks??=[]).push(0-t,i),o&&((e.preOrderHooks??=[]).push(t,o),(e.preOrderCheckHooks??=[]).push(t,o))}function lx(t,n){for(let e=n.directiveStart,r=n.directiveEnd;e<r;e++){let o=t.data[e].type.prototype,{ngAfterContentInit:a,ngAfterContentChecked:s,ngAfterViewInit:l,ngAfterViewChecked:c,ngOnDestroy:d}=o;a&&(t.contentHooks??=[]).push(-e,a),s&&((t.contentHooks??=[]).push(e,s),(t.contentCheckHooks??=[]).push(e,s)),l&&(t.viewHooks??=[]).push(-e,l),c&&((t.viewHooks??=[]).push(e,c),(t.viewCheckHooks??=[]).push(e,c)),d!=null&&(t.destroyHooks??=[]).push(e,d)}}function Sd(t,n,e){cx(t,n,3,e)}function Ed(t,n,e,r){(t[Q]&3)===e&&cx(t,n,e,r)}function Ap(t,n){let e=t[Q];(e&3)===n&&(e&=16383,e+=1,t[Q]=e)}function cx(t,n,e,r){let i=r!==void 0?t[Bi]&65535:0,o=r??-1,a=n.length-1,s=0;for(let l=i;l<a;l++)if(typeof n[l+1]=="number"){if(s=n[l],r!=null&&s>=r)break}else n[l]<0&&(t[Bi]+=65536),(s<o||o==-1)&&(bM(t,e,n,l),t[Bi]=(t[Bi]&4294901760)+l+2),l++}function __(t,n){Ne(Ce.LifecycleHookStart,t,n);let e=O(null);try{n.call(t)}finally{O(e),Ne(Ce.LifecycleHookEnd,t,n)}}function bM(t,n,e,r){let i=e[r]<0,o=e[r+1],a=i?-e[r]:e[r],s=t[a];i?t[Q]>>14<t[Bi]>>16&&(t[Q]&3)===n&&(t[Q]+=16384,__(s,o)):__(s,o)}var Zo=-1,Zi=class{factory;name;injectImpl;resolving=!1;canSeeViewProviders;multi;componentProviders;index;providerFactory;constructor(n,e,r,i){this.factory=n,this.name=i,this.canSeeViewProviders=e,this.injectImpl=r}};function vM(t){return(t.flags&8)!==0}function yM(t){return(t.flags&16)!==0}function _M(t,n,e){let r=0;for(;r<e.length;){let i=e[r];if(typeof i=="number"){if(i!==0)break;r++;let o=e[r++],a=e[r++],s=e[r++];t.setAttribute(n,a,s,o)}else{let o=i,a=e[++r];xM(o)?t.setProperty(n,o,a):t.setAttribute(n,o,a),r++}}return r}function dx(t){return t===3||t===4||t===6}function xM(t){return t.charCodeAt(0)===64}function Xo(t,n){if(!(n===null||n.length===0))if(t===null||t.length===0)t=n.slice();else{let e=-1;for(let r=0;r<n.length;r++){let i=n[r];typeof i=="number"?e=i:e===0||(e===-1||e===2?x_(t,e,i,null,n[++r]):x_(t,e,i,null,null))}}return t}function x_(t,n,e,r,i){let o=0,a=t.length;if(n===-1)a=-1;else for(;o<t.length;){let s=t[o++];if(typeof s=="number"){if(s===n){a=-1;break}else if(s>n){a=o-1;break}}}for(;o<t.length;){let s=t[o];if(typeof s=="number")break;if(s===e){i!==null&&(t[o+1]=i);return}o++,i!==null&&o++}a!==-1&&(t.splice(a,0,n),o=a+1),t.splice(o++,0,e),i!==null&&t.splice(o++,0,i)}function ux(t){return t!==Zo}function kd(t){return t&32767}function CM(t){return t>>16}function Nd(t,n){let e=CM(t),r=n;for(;e>0;)r=r[Qr],e--;return r}var $p=!0;function Td(t){let n=$p;return $p=t,n}var wM=256,fx=wM-1,mx=5,SM=0,Zn={};function EM(t,n,e){let r;typeof e=="string"?r=e.charCodeAt(0)||0:Object.hasOwn(e,Vi)&&(r=e[Vi]),r==null&&(r=e[Vi]=SM++);let i=r&fx,o=1<<i;n.data[t+(i>>mx)]|=o}function Ad(t,n){let e=px(t,n);if(e!==-1)return e;let r=n[H];r.firstCreatePass&&(t.injectorIndex=n.length,Rp(r.data,t),Rp(n,null),Rp(r.blueprint,null));let i=Eh(t,n),o=t.injectorIndex;if(ux(i)){let a=kd(i),s=Nd(i,n),l=s[H].data;for(let c=0;c<8;c++)n[o+c]=s[a+c]|l[a+c]}return n[o+8]=i,o}function Rp(t,n){t.push(0,0,0,0,0,0,0,0,n)}function px(t,n){return t.injectorIndex===-1||t.parent&&t.parent.injectorIndex===t.injectorIndex||n[t.injectorIndex+8]===null?-1:t.injectorIndex}function Eh(t,n){if(t.parent&&t.parent.injectorIndex!==-1)return t.parent.injectorIndex;let e=0,r=null,i=n;for(;i!==null;){if(r=yx(i),r===null)return Zo;if(e++,i=i[Qr],r.injectorIndex!==-1)return r.injectorIndex|e<<16}return Zo}function Wp(t,n,e){EM(t,n,e)}function DM(t,n){if(n==="class")return t.classes;if(n==="style")return t.styles;let e=t.attrs;if(e){let r=e.length,i=0;for(;i<r;){let o=e[i];if(dx(o))break;if(o===0)i=i+2;else if(typeof o=="number")for(i++;i<r&&typeof e[i]=="string";)i++;else{if(o===n)return e[i+1];i=i+2}}}return null}function hx(t,n,e){if(e&8||t!==void 0)return t;Qc(n,"NodeInjector")}function gx(t,n,e,r){if(e&8&&r===void 0&&(r=null),(e&3)===0){let i=t[_r],o=Vt(void 0);try{return i?i.get(n,r,e&8):Xm(n,r,e&8)}finally{Vt(o)}}return hx(r,n,e)}function bx(t,n,e,r=0,i){if(t!==null){if(n[Q]&2048&&!(r&2)){let a=NM(t,n,e,r,Zn);if(a!==Zn)return a}let o=vx(t,n,e,r,Zn);if(o!==Zn)return o}return gx(n,e,r,i)}function vx(t,n,e,r,i){let o=MM(e);if(typeof o=="function"){if(!Sp(n,t,r))return r&1?hx(i,e,r):gx(n,e,r,i);try{let a;if(a=o(r),a==null&&!(r&8))Qc(e);else return a}finally{Ep()}}else if(typeof o=="number"){let a=null,s=px(t,n),l=Zo,c=r&1?n[Tt][wt]:null;for((s===-1||r&4)&&(l=s===-1?Eh(t,n):n[s+8],l===Zo||!w_(r,!1)?s=-1:(a=n[H],s=kd(l),n=Nd(l,n)));s!==-1;){let d=n[H];if(C_(o,s,d.data)){let u=IM(s,n,e,a,r,c);if(u!==Zn)return u}l=n[s+8],l!==Zo&&w_(r,n[H].data[s+8]===c)&&C_(o,s,n)?(a=d,s=kd(l),n=Nd(l,n)):s=-1}}return i}function IM(t,n,e,r,i,o){let a=n[H],s=a.data[t+8],l=r==null?Cr(s)&&$p:r!=a&&(s.type&3)!==0,c=i&1&&o===s,d=Dd(s,a,e,l,c);return d!==null?Is(n,a,d,s,i):Zn}function Dd(t,n,e,r,i){let o=t.providerIndexes,a=n.data,s=o&1048575,l=t.directiveStart,c=t.directiveEnd,d=o>>20,u=r?s:s+d,p=i?s+d:c;for(let m=u;m<p;m++){let g=a[m];if(m<l&&e===g||m>=l&&g.type===e)return m}if(i){let m=a[l];if(m&&Kn(m)&&m.type===e)return l}return null}function Is(t,n,e,r,i){let o=t[e],a=n.data;if(o instanceof Zi){let s=o;if(s.resolving)throw Zm("");let l=Td(s.canSeeViewProviders);s.resolving=!0;let c=a[e].type||a[e],d,u=s.injectImpl?Vt(s.injectImpl):null,p=Sp(t,r,0);try{o=t[e]=s.factory(void 0,i,a,t,r),n.firstCreatePass&&e>=r.directiveStart&&gM(e,a[e],n)}finally{u!==null&&Vt(u),Td(l),s.resolving=!1,Ep()}}return o}function MM(t){if(typeof t=="string")return t.charCodeAt(0)||0;let n=Object.hasOwn(t,Vi)?t[Vi]:void 0;return typeof n=="number"?n>=0?n&fx:kM:n}function C_(t,n,e){let r=1<<t;return!!(e[n+(t>>mx)]&r)}function w_(t,n){return!(t&2)&&!(t&1&&n)}var Sr=class{_tNode;_lView;constructor(n,e){this._tNode=n,this._lView=e}get(n,e,r){return bx(this._tNode,this._lView,n,Oi(r),e)}};function kM(){return new Sr(ft(),$())}function Gt(t){return Os(()=>{let n=t.prototype.constructor,e=n[is]||Gp(n),r=Object.prototype,i=Object.getPrototypeOf(t.prototype).constructor;for(;i&&i!==r;){let o=i[is]||Gp(i);if(o&&o!==e)return o;i=Object.getPrototypeOf(i)}return o=>new o})}function Gp(t){return Wm(t)?()=>{let n=Gp(Ct(t));return n&&n()}:Kr(t)}function NM(t,n,e,r,i){let o=t,a=n;for(;o!==null&&a!==null&&a[Q]&2048&&!Wo(a);){let s=vx(o,a,e,r|2,Zn);if(s!==Zn)return s;r&=-5;let l=o.parent;if(!l){let c=a[op];if(c){let d=c.get(e,Zn,r);if(d!==Zn)return d}l=yx(a),a=a[Qr]}o=l}return i}function yx(t){let n=t[H],e=n.type;return e===2?n.declTNode:e===1?t[wt]:null}function Fs(t){return DM(ft(),t)}function M(t){return{token:t.token,providedIn:t.autoProvided===!1?null:"root",factory:t.factory,value:void 0}}function TM(){return na(ft(),$())}function na(t,n){return new V(nn(t,n))}var V=(()=>{class t{nativeElement;constructor(e){this.nativeElement=e}static __NG_ELEMENT_ID__=TM}return t})();function _x(t){return t instanceof V?t.nativeElement:t}function AM(){return this._results[Symbol.iterator]()}var Er=class{_emitDistinctChangesOnly;dirty=!0;_onDirty=void 0;_results=[];_changesDetected=!1;_changes=void 0;length=0;first=void 0;last=void 0;get changes(){return this._changes??=new D}constructor(n=!1){this._emitDistinctChangesOnly=n}get(n){return this._results[n]}map(n){return this._results.map(n)}filter(n){return this._results.filter(n)}find(n){return this._results.find(n)}reduce(n,e){return this._results.reduce(n,e)}forEach(n){this._results.forEach(n)}some(n){return this._results.some(n)}toArray(){return this._results.slice()}toString(){return this._results.toString()}reset(n,e){this.dirty=!1;let r=Ay(n);(this._changesDetected=!Ty(this._results,r,e))&&(this._results=r,this.length=r.length,this.last=r[this.length-1],this.first=r[0])}notifyOnChanges(){this._changes!==void 0&&(this._changesDetected||!this._emitDistinctChangesOnly)&&this._changes.next(this)}onDirty(n){this._onDirty=n}setDirty(){this.dirty=!0,this._onDirty?.()}destroy(){this._changes!==void 0&&(this._changes.complete(),this._changes.unsubscribe())}[Symbol.iterator]=AM};function xx(t){return(t.flags&128)===128}var Dh=(function(t){return t[t.OnPush=0]="OnPush",t[t.Eager=1]="Eager",t[t.Default=1]="Default",t})(Dh||{}),Cx=new Map,RM=0;function OM(){return RM++}function FM(t){Cx.set(t[ps],t)}function qp(t){Cx.delete(t[ps])}var S_="__ngContext__";function Qo(t,n){xr(n)?(t[S_]=n[ps],FM(n)):t[S_]=n}function wx(t){return Ex(t[Ho])}function Sx(t){return Ex(t[vn])}function Ex(t){for(;t!==null&&!yn(t);)t=t[vn];return t}var Yp;function Ih(t){Yp=t}function Dx(){if(Yp!==void 0)return Yp;if(typeof document<"u")return document;throw new S(210,!1)}var Ix="r";var Mx="di";var kx=!1,Nx=new v("",{factory:()=>kx});var E_=new WeakMap;function PM(t,n){if(t==null||typeof t!="object")return;let e=E_.get(t);e||(e=new WeakSet,E_.set(t,e)),e.add(n)}var LM=(t,n,e,r)=>{};function VM(t,n,e,r){LM(t,n,e,r)}function Gd(t){return(t.flags&32)===32}var jM=()=>null;function Tx(t,n,e=!1){return jM(t,n,e)}function Ax(t,n){let e=t.contentQueries;if(e!==null){let r=O(null);try{for(let i=0;i<e.length;i+=2){let o=e[i],a=e[i+1];if(a!==-1){let s=t.data[a];vs(o),s.contentQueries(2,n[a],a)}}}finally{O(r)}}}function Kp(t,n,e){vs(0);let r=O(null);try{n(t,e)}finally{O(r)}}function Mh(t,n,e){if(sp(n)){let r=O(null);try{let i=n.directiveStart,o=n.directiveEnd;for(let a=i;a<o;a++){let s=t.data[a];if(s.contentQueries){let l=e[a];s.contentQueries(1,l,a)}}}finally{O(r)}}}var Pn=(function(t){return t[t.Emulated=0]="Emulated",t[t.None=2]="None",t[t.ShadowDom=3]="ShadowDom",t[t.ExperimentalIsolatedShadowDom=4]="ExperimentalIsolatedShadowDom",t})(Pn||{}),Dr=class{changingThisBreaksApplicationSecurity;constructor(n){this.changingThisBreaksApplicationSecurity=n}toString(){return`SafeValue must use [property]=binding: ${this.changingThisBreaksApplicationSecurity}`}},Zp=class extends Dr{getTypeName(){return"HTML"}},Xp=class extends Dr{getTypeName(){return"Style"}},Qp=class extends Dr{getTypeName(){return"Script"}},Jp=class extends Dr{getTypeName(){return"URL"}},eh=class extends Dr{getTypeName(){return"ResourceURL"}};function an(t){return t instanceof Dr?t.changingThisBreaksApplicationSecurity:t}function Ir(t,n){let e=Rx(t);if(e!=null&&e!==n){if(e==="ResourceURL"&&n==="URL")return!0;throw new Error(`Required a safe ${n}, got a ${e} (see ${$m})`)}return e===n}function Rx(t){return t instanceof Dr&&t.getTypeName()||null}function kh(t){return new Zp(t)}function Nh(t){return new Xp(t)}function Th(t){return new Qp(t)}function Ah(t){return new Jp(t)}function Rh(t){return new eh(t)}var BM={"http://www.w3.org/2000/svg":Li,"http://www.w3.org/1998/Math/MathML":rd},_d;function UM(){if(_d===void 0&&(_d=null,bn.trustedTypes))try{_d=bn.trustedTypes.createPolicy("angular",{createHTML:t=>t,createScript:t=>t,createScriptURL:t=>t})}catch{}return _d}function qd(t){return UM()?.createHTML(t)||t}var xd;function HM(){if(xd===void 0&&(xd=null,bn.trustedTypes))try{xd=bn.trustedTypes.createPolicy("angular#unsafe-bypass",{createHTML:t=>t,createScript:t=>t,createScriptURL:t=>t})}catch{}return xd}function D_(t){return HM()?.createScriptURL(t)||t}function zM(t){let n=new nh(t);return $M()?new th(n):n}var th=class{inertDocumentHelper;constructor(n){this.inertDocumentHelper=n}getInertBodyElement(n){n="<body><remove></remove>"+n;try{let e=new window.DOMParser().parseFromString(qd(n),"text/html").body;return e===null?this.inertDocumentHelper.getInertBodyElement(n):(e.firstChild?.remove(),e)}catch{return null}}},nh=class{defaultDoc;inertDocument;constructor(n){this.defaultDoc=n,this.inertDocument=this.defaultDoc.implementation.createHTMLDocument("sanitization-inert")}getInertBodyElement(n){let e=this.inertDocument.createElement("template");return e.innerHTML=qd(n),e}};function $M(){try{return!!new window.DOMParser().parseFromString(qd(""),"text/html")}catch{return!1}}var WM=/^(?!javascript:)(?:[a-z0-9+.-]+:|[^&:\/?#]*(?:[\/?#]|$))/i;function Ps(t){return t=String(t),t.match(WM)?t:"unsafe:"+t}function Mr(t){let n=Object.create(null);for(let e of t.split(","))n[e]=!0;return n}function Ls(...t){let n=Object.create(null);for(let e of t)for(let r in e)Object.hasOwn(e,r)&&(n[r]=!0);return n}var Ox=Mr("area,br,col,hr,img,wbr"),Fx=Mr("colgroup,dd,dt,li,p,tbody,td,tfoot,th,thead,tr"),Px=Mr("rp,rt"),GM=Ls(Px,Fx),qM=Ls(Fx,Mr("address,article,aside,blockquote,caption,center,del,details,dialog,dir,div,dl,figure,figcaption,footer,h1,h2,h3,h4,h5,h6,header,hgroup,hr,ins,main,map,menu,nav,ol,pre,section,summary,table,ul")),YM=Ls(Px,Mr("a,abbr,acronym,audio,b,bdi,bdo,big,br,cite,code,del,dfn,em,font,i,img,ins,kbd,label,map,mark,picture,q,ruby,rp,rt,s,samp,small,source,span,strike,strong,sub,sup,time,track,tt,u,var,video")),I_=Ls(Ox,qM,YM,GM),Lx=Mr("background,cite,href,itemtype,longdesc,poster,src,xlink:href"),KM=Mr("abbr,accesskey,align,alt,autoplay,axis,bgcolor,border,cellpadding,cellspacing,class,clear,color,cols,colspan,compact,controls,coords,datetime,default,dir,download,face,headers,height,hidden,hreflang,hspace,ismap,itemscope,itemprop,kind,label,lang,language,loop,media,muted,nohref,nowrap,open,preload,rel,rev,role,rows,rowspan,rules,scope,scrolling,shape,size,sizes,span,srclang,srcset,start,summary,tabindex,target,title,translate,type,usemap,valign,value,vspace,width"),ZM=Mr("aria-activedescendant,aria-atomic,aria-autocomplete,aria-busy,aria-checked,aria-colcount,aria-colindex,aria-colspan,aria-controls,aria-current,aria-describedby,aria-details,aria-disabled,aria-dropeffect,aria-errormessage,aria-expanded,aria-flowto,aria-grabbed,aria-haspopup,aria-hidden,aria-invalid,aria-keyshortcuts,aria-label,aria-labelledby,aria-level,aria-live,aria-modal,aria-multiline,aria-multiselectable,aria-orientation,aria-owns,aria-placeholder,aria-posinset,aria-pressed,aria-readonly,aria-relevant,aria-required,aria-roledescription,aria-rowcount,aria-rowindex,aria-rowspan,aria-selected,aria-setsize,aria-sort,aria-valuemax,aria-valuemin,aria-valuenow,aria-valuetext"),XM=Ls(Lx,KM,ZM),QM=Mr("script,style,template"),rh=class{sanitizedSomething=!1;buf=[];sanitizeChildren(n){let e=n.firstChild,r=!0,i=[];for(;e;){if(e.nodeType===Node.ELEMENT_NODE?r=this.startElement(e):e.nodeType===Node.TEXT_NODE?this.chars(e.nodeValue):this.sanitizedSomething=!0,r&&e.firstChild){i.push(e),e=tk(e);continue}for(;e;){e.nodeType===Node.ELEMENT_NODE&&this.endElement(e);let o=ek(e);if(o){e=o;break}e=i.pop()}}return this.buf.join("")}startElement(n){let e=M_(n).toLowerCase();if(!Object.hasOwn(I_,e))return this.sanitizedSomething=!0,!Object.hasOwn(QM,e);this.buf.push("<"),this.buf.push(e);let r=n.attributes;for(let i=0;i<r.length;i++){let o=r.item(i),a=o.name,s=a.toLowerCase();if(!Object.hasOwn(XM,s)){this.sanitizedSomething=!0;continue}let l=o.value;Lx[s]&&(l=Ps(l)),this.buf.push(" ",a,'="',k_(l),'"')}return this.buf.push(">"),!0}endElement(n){let e=M_(n).toLowerCase();Object.hasOwn(I_,e)&&!Object.hasOwn(Ox,e)&&(this.buf.push("</"),this.buf.push(e),this.buf.push(">"))}chars(n){this.buf.push(k_(n))}};function JM(t,n){return(t.compareDocumentPosition(n)&Node.DOCUMENT_POSITION_CONTAINED_BY)!==Node.DOCUMENT_POSITION_CONTAINED_BY}function ek(t){let n=t.nextSibling;if(n&&t!==n.previousSibling)throw Vx(n);return n}function tk(t){let n=t.firstChild;if(n&&JM(t,n))throw Vx(n);return n}function M_(t){let n=t.nodeName;return typeof n=="string"?n:"FORM"}function Vx(t){return new Error(`Failed to sanitize html because the element is clobbered: ${t.outerHTML}`)}var nk=/[\uD800-\uDBFF][\uDC00-\uDFFF]/g,rk=/([^\#-~ |!])/g;function k_(t){return t.replace(/&/g,"&amp;").replace(nk,function(n){let e=n.charCodeAt(0),r=n.charCodeAt(1);return"&#"+((e-55296)*1024+(r-56320)+65536)+";"}).replace(rk,function(n){return"&#"+n.charCodeAt(0)+";"}).replace(/</g,"&lt;").replace(/>/g,"&gt;")}var Cd;function Oh(t,n){let e=null;try{Cd=Cd||zM(t);let r=n?String(n):"";e=Cd.getInertBodyElement(r);let i=5,o=r;do{if(i===0)throw new Error("Failed to sanitize html because the input is unstable");i--,r=o,o=e.innerHTML,e=Cd.getInertBodyElement(r)}while(r!==o);let s=new rh().sanitizeChildren(N_(e)||e);return qd(s)}finally{if(e){let r=N_(e)||e;for(;r.firstChild;)r.firstChild.remove()}}}function N_(t){return"content"in t&&ik(t)?t.content:null}function ik(t){return t.nodeType===Node.ELEMENT_NODE&&t.nodeName==="TEMPLATE"}var ok=/^>|^->|<!--|-->|--!>|<!-$/g,ak=/(<|>)/g,sk="\u200B$1\u200B";function lk(t){return t.replace(ok,n=>n.replace(ak,sk))}function ck(t,n){return t.createText(n)}function dk(t,n,e){t.setValue(n,e)}function uk(t,n){return t.createComment(lk(n))}function jx(t,n,e){return t.createElement(n,e)}function Ki(t,n,e,r,i){t.insertBefore(n,e,r,i)}function Bx(t,n,e){t.appendChild(n,e)}function T_(t,n,e,r,i){r!==null?Ki(t,n,e,r,i):Bx(t,n,e)}function Ux(t,n,e,r){t.removeChild(null,n,e,r)}function fk(t,n,e){t.setAttribute(n,"style",e)}function mk(t,n,e){e===""?t.removeAttribute(n,"class"):t.setAttribute(n,"class",e)}function Hx(t,n,e){let{mergedAttrs:r,classes:i,styles:o}=e;r!==null&&_M(t,n,r),i!==null&&mk(t,n,i),o!==null&&fk(t,n,o)}function pk(t,n=!0){if(t[0]!=":")return[null,t];let e=t.indexOf(":",1);if(e===-1){if(n)throw new Error(`Unsupported format "${t}" expecting ":namespace:name"`);return[null,t]}return[t.slice(1,e),t.slice(e+1)]}function zx(t){let n=Wx();return n?n.sanitize(Se.URL,t)||"":Ir(t,"URL")?an(t):Ps(vr(t))}function $x(t){let n=Wx();if(n)return D_(n.sanitize(Se.RESOURCE_URL,t)||"");if(Ir(t,"ResourceURL"))return D_(an(t));throw new S(-904,!1)}function hk(t,n){switch(gk(t,n)){case Se.RESOURCE_URL:return $x;case Se.URL:return zx;default:return null}}function Fh(t,n,e){return hk(n,e)?.(t)??t}function Wx(){let t=$();return t&&t[Rn].sanitizer}function gk(t,n){let[e,r]=bk(t);return Hy(r,n,e)}function bk(t){t=t.toLowerCase();let n=pk(t,!1);if(n[0])return n;let r=Cn()===-1?null:Gi(),i=r?.namespace;if(t==="#host"&&r?.type===2){let o=nn(r,$());if(o.tagName&&(t=o.tagName.toLowerCase()),i==null){let a=o.namespaceURI;i=a&&BM[a]}}return[i,t]}function vk(t){return t instanceof Function?t():t}function yk(t,n,e){let r=t.length;for(;;){let i=t.indexOf(n,e);if(i===-1)return i;if(i===0||t.charCodeAt(i-1)<=32){let o=n.length;if(i+o===r||t.charCodeAt(i+o)<=32)return i}e=i+1}}var Gx="ng-template";function _k(t,n,e,r){let i=0;if(r){for(;i<n.length&&typeof n[i]=="string";i+=2)if(n[i]==="class"&&yk(n[i+1].toLowerCase(),e,0)!==-1)return!0}else if(Ph(t))return!1;if(i=n.indexOf(1,i),i>-1){let o;for(;++i<n.length&&typeof(o=n[i])=="string";)if(o.toLowerCase()===e)return!0}return!1}function Ph(t){return t.type===4&&t.value!==Gx}function xk(t,n,e){let r=t.type===4&&!e?Gx:t.value;return n===r}function Ck(t,n,e){let r=4,i=t.attrs,o=i!==null?Ek(i):0,a=!1;for(let s=0;s<n.length;s++){let l=n[s];if(typeof l=="number"){if(!a&&!On(r)&&!On(l))return!1;if(a&&On(l))continue;a=!1,r=l|r&1;continue}if(!a)if(r&4){if(r=2|r&1,l!==""&&!xk(t,l,e)||l===""&&n.length===1){if(On(r))return!1;a=!0}}else if(r&8){if(i===null||!_k(t,i,l,e)){if(On(r))return!1;a=!0}}else{let c=n[++s],d=wk(l,i,Ph(t),e);if(d===-1){if(On(r))return!1;a=!0;continue}if(c!==""){let u;if(d>o?u="":u=i[d+1].toLowerCase(),r&2&&c!==u){if(On(r))return!1;a=!0}}}}return On(r)||a}function On(t){return(t&1)===0}function wk(t,n,e,r){if(n===null)return-1;let i=0;if(r||!e){let o=!1;for(;i<n.length;){let a=n[i];if(a===t)return i;if(a===3||a===6)o=!0;else if(a===1||a===2){let s=n[++i];for(;typeof s=="string";)s=n[++i];continue}else{if(a===4)break;if(a===0){i+=4;continue}}i+=o?1:2}return-1}else return Dk(n,t)}function qx(t,n,e=!1){for(let r=0;r<n.length;r++)if(Ck(t,n[r],e))return!0;return!1}function Sk(t){let n=t.attrs;if(n!=null){let e=n.indexOf(5);if((e&1)===0)return n[e+1]}return null}function Ek(t){for(let n=0;n<t.length;n++){let e=t[n];if(dx(e))return n}return t.length}function Dk(t,n){let e=t.indexOf(4);if(e>-1)for(e++;e<t.length;){let r=t[e];if(typeof r=="number")return-1;if(r===n)return e;e++}return-1}function Ik(t,n){e:for(let e=0;e<n.length;e++){let r=n[e];if(t.length===r.length){for(let i=0;i<t.length;i++)if(t[i]!==r[i])continue e;return!0}}return!1}function A_(t,n){return t?":not("+n.trim()+")":n}function Mk(t){let n=t[0],e=1,r=2,i="",o=!1;for(;e<t.length;){let a=t[e];if(typeof a=="string")if(r&2){let s=t[++e];i+="["+a+(s.length>0?'="'+s+'"':"")+"]"}else r&8?i+="."+a:r&4&&(i+=" "+a);else i!==""&&!On(a)&&(n+=A_(o,i),i=""),r=a,o=o||!On(r);e++}return i!==""&&(n+=A_(o,i)),n}function kk(t){return t.map(Mk).join(",")}function Nk(t){let n=[],e=[],r=1,i=2;for(;r<t.length;){let o=t[r];if(typeof o=="string")i===2?o!==""&&n.push(o,t[++r]):i===8&&e.push(o);else{if(!On(i))break;i=o}r++}return e.length&&n.push(1,...e),n}var Rt={},Xn=(function(t){return t[t.Important=1]="Important",t[t.DashCase=2]="DashCase",t})(Xn||{}),Tk;function Lh(t,n){return Tk(t,n)}var Vh=new Set;var k$=typeof document<"u"&&typeof document?.documentElement?.getAnimations=="function";var ih=new WeakMap;function Yx(t){return t?t[Qr]??t:null}var Yo=new WeakSet;function Ak(t,n,e){let r=ih.get(t);if(!r||r.length===0)return;let i=n.parentNode,o=n.previousSibling,a=Yx(e);for(let s=r.length-1;s>=0;s--){let{el:l,declarationView:c}=r[s],d=l.parentNode;l===n?(r.splice(s,1),Yo.add(l),l.dispatchEvent(new CustomEvent("animationend",{detail:{cancel:!0}}))):o&&l===o?(r.splice(s,1),l.dispatchEvent(new CustomEvent("animationend",{detail:{cancel:!0}})),l.parentNode?.removeChild(l)):d&&i&&d!==i&&(a===null||c===null||a===c)&&(r.splice(s,1),l.dispatchEvent(new CustomEvent("animationend",{detail:{cancel:!0}})),l.parentNode?.removeChild(l))}}function Rk(t,n,e){let r=Yx(e),i=ih.get(t);i?i.some(o=>o.el===n)||i.push({el:n,declarationView:r}):ih.set(t,[{el:n,declarationView:r}])}var Yd=(function(t){return t[t.CHANGE_DETECTION=0]="CHANGE_DETECTION",t[t.AFTER_NEXT_RENDER=1]="AFTER_NEXT_RENDER",t})(Yd||{}),Ln=new v(""),R_=new Set;function kr(t){R_.has(t)||(R_.add(t),performance?.mark?.("mark_feature_usage",{detail:{feature:t}}))}var Kd=(()=>{class t{impl=null;execute(){this.impl?.execute()}static \u0275prov=re({token:t,providedIn:"root",factory:()=>new t})}return t})(),jh=[0,1,2,3],Bh=(()=>{class t{ngZone=f(A);scheduler=f(Gn);errorHandler=f(jt,{optional:!0});sequences=new Set;deferredRegistrations=new Set;executing=!1;constructor(){f(Ln,{optional:!0})}execute(){let e=this.sequences.size>0;e&&Ne(Ce.AfterRenderHooksStart),this.executing=!0;for(let r of jh)for(let i of this.sequences)if(!(i.erroredOrDestroyed||!i.hooks[r]))try{i.pipelinedValue=this.ngZone.runOutsideAngular(()=>this.maybeTrace(()=>{let o=i.hooks[r];return o(i.pipelinedValue)},i.snapshot))}catch(o){i.erroredOrDestroyed=!0,this.errorHandler?.handleError(o)}this.executing=!1;for(let r of this.sequences)r.afterRun(),r.once&&(this.sequences.delete(r),r.destroy());for(let r of this.deferredRegistrations)this.sequences.add(r);this.deferredRegistrations.size>0&&this.scheduler.notify(7),this.deferredRegistrations.clear(),e&&Ne(Ce.AfterRenderHooksEnd)}register(e){let{view:r}=e;r!==void 0?((r[Ui]??=[]).push(e),Wi(r),r[Q]|=8192):this.addSequence(e)}addSequence(e){this.executing?this.deferredRegistrations.add(e):this.sequences.add(e),this.scheduler.notify(7)}unregister(e){this.executing&&this.sequences.has(e)?(e.erroredOrDestroyed=!0,e.pipelinedValue=void 0,e.once=!0):(this.sequences.delete(e),this.deferredRegistrations.delete(e))}maybeTrace(e,r){return r?r.run(Yd.AFTER_NEXT_RENDER,e):e()}static \u0275prov=re({token:t,providedIn:"root",factory:()=>new t})}return t})(),Ms=class{impl;hooks;view;once;snapshot;erroredOrDestroyed=!1;pipelinedValue=void 0;unregisterOnDestroy;constructor(n,e,r,i,o,a=null){this.impl=n,this.hooks=e,this.view=r,this.once=i,this.snapshot=a,this.unregisterOnDestroy=o?.onDestroy(()=>this.destroy())}afterRun(){this.erroredOrDestroyed=!1,this.pipelinedValue=void 0,this.snapshot?.dispose(),this.snapshot=null}destroy(){this.impl.unregister(this),this.unregisterOnDestroy?.();let n=this.view?.[Ui];n&&(this.view[Ui]=n.filter(e=>e!==this))}};function Nr(t,n){let e=n?.injector??f(pe);return kr("NgAfterNextRender"),Fk(t,e,n,!0)}function Ok(t){return t instanceof Function?[void 0,void 0,t,void 0]:[t.earlyRead,t.write,t.mixedReadWrite,t.read]}function Fk(t,n,e,r){let i=n.get(Kd);i.impl??=n.get(Bh);let o=n.get(Ln,null,{optional:!0}),a=e?.manualCleanup!==!0?n.get(dt):null,s=n.get(qo,null,{optional:!0}),l=new Ms(i.impl,Ok(t),s?.view,r,a,o?.snapshot(null));return i.impl.register(l),l}var oh=null,Kx=null;function O_(t,n,e,r){oh?.maybeQueueEnterAnimation(t,n,e,r)}function F_(t,n,e,r){oh===null?r(!1):oh.runLeaveAnimationsWithCallback(t,n,e,r)}function Pk(t){Kx?.initViewDetachAnimations(t)}function Lk(t){Kx?.clearViewDetachAnimations(t)}function Ko(t,n,e,r,i,o,a,s){if(i!=null){let l,c=!1;yn(i)?l=i:xr(i)&&(c=!0,i=i[An]);let d=St(i);t===0&&r!==null?(O_(s,r,o,e),a==null?Bx(n,r,d):Ki(n,r,d,a||null,!0)):t===1&&r!==null?(Ki(n,r,d,a||null,!0),Ak(o,d,s),Yo.has(d)||O_(s,r,o,e)):t===2?(s?.[By]?.leave?.has(o.index)&&Rk(o,d,s),Yo.delete(d),F_(s,o,e,u=>{if(Yo.has(d)){Yo.delete(d);return}Ux(n,d,c,u)})):t===3&&(Yo.delete(d),F_(s,o,e,()=>{n.destroyNode(d)})),l!=null&&Yk(n,t,e,l,o,r,a)}}function Vk(t,n){Zx(t,n),n[An]=null,n[wt]=null}function jk(t,n,e,r,i,o){r[An]=i,r[wt]=n,Xd(t,r,e,1,i,o)}function Zx(t,n){n[Rn].changeDetectionScheduler?.notify(9),Xd(t,n,n[Pe],2,null,null)}function Bk(t){let n=t[Ho];if(!n)return Op(t[H],t);for(;n;){let e=null;if(xr(n))e=n[Ho];else{let r=n[Qe];r&&(e=r)}if(!e){for(;n&&!n[vn]&&n!==t;)xr(n)&&Op(n[H],n),n=n[it];n===null&&(n=t),xr(n)&&Op(n[H],n),e=n&&n[vn]}n=e}}function Uh(t,n){let e=t[zi],r=e.indexOf(n);e.splice(r,1)}function Zd(t,n){if($i(n))return;let e=n[Pe];e.destroyNode&&Xd(t,n,e,3,null,null),Bk(n)}function Op(t,n){if($i(n))return;let e=O(null);try{n[Q]&=-129,n[Q]|=256,n[tn]&&Wr(n[tn]),Hk(t,n),Uk(t,n),n[H].type===1&&n[Pe].destroy();let r=n[Jr];if(r!==null&&yn(n[it])){r!==n[it]&&Uh(r,n);let i=n[Yn];i!==null&&i.detachView(t)}qp(n)}finally{O(e)}}function Uk(t,n){let e=t.cleanup,r=n[Uo];if(e!==null)for(let a=0;a<e.length-1;a+=2)if(typeof e[a]=="string"){let s=e[a+3];s>=0?r[s]():r[-s].unsubscribe(),a+=2}else{let s=r[e[a+1]];e[a].call(s)}r!==null&&(n[Uo]=null);let i=n[hr];if(i!==null){n[hr]=null;for(let a=0;a<i.length;a++){let s=i[a];s()}}let o=n[gr];if(o!==null){n[gr]=null;for(let a of o)a.destroy()}}function Hk(t,n){let e;if(t!=null&&(e=t.destroyHooks)!=null)for(let r=0;r<e.length;r+=2){let i=n[e[r]];if(!(i instanceof Zi)){let o=e[r+1];if(Array.isArray(o))for(let a=0;a<o.length;a+=2){let s=i[o[a]],l=o[a+1];Ne(Ce.LifecycleHookStart,s,l);try{l.call(s)}finally{Ne(Ce.LifecycleHookEnd,s,l)}}else{Ne(Ce.LifecycleHookStart,i,o);try{o.call(i)}finally{Ne(Ce.LifecycleHookEnd,i,o)}}}}}function Xx(t,n,e){if(n===null)throw new S(510,!1);return zk(t,n.parent,e)}function zk(t,n,e){let r=n;for(;r!==null&&r.type&168;)n=r,r=n.parent;if(r===null)return e[An];if(Cr(r)){let{encapsulation:i}=t.data[r.directiveStart+r.componentOffset];if(i===Pn.None||i===Pn.Emulated)return null}return nn(r,e)}function Qx(t,n,e){return Wk(t,n,e)}function $k(t,n,e){return t.type&40?nn(t,e):null}var Wk=$k,P_;function Hh(t,n,e,r){let i=Xx(t,r,n),o=n[Pe],a=r.parent||n[wt],s=Qx(a,r,n);if(i!=null)if(Array.isArray(e))for(let l=0;l<e.length;l++)T_(o,i,e[l],s,!1);else T_(o,i,e,s,!1);P_!==void 0&&P_(o,r,n,e,i)}function Ss(t,n){if(n!==null){let e=n.type;if(e&3)return nn(n,t);if(e&4)return ah(-1,t[n.index]);if(e&8){let r=n.child;if(r!==null)return Ss(t,r);{let i=t[n.index];return yn(i)?ah(-1,i):St(i)}}else{if(e&128)return Ss(t,n.next);if(e&32)return Lh(n,t)()||St(t[n.index]);{let r=Jx(t,n);if(r!==null){if(Array.isArray(r))return r[0];let i=br(t[Tt]);return Ss(i,r)}else return Ss(t,n.next)}}}return null}function Jx(t,n){if(n!==null){let r=t[Tt][wt],i=n.projection;return r.projection[i]}return null}function ah(t,n){let e=Qe+t+1;if(e<n.length){let r=n[e],i=r[H].firstChild;if(i!==null)return Ss(r,i)}return n[Hi]}function zh(t,n,e,r,i,o,a){for(;e!=null;){let s=r[_r];if(e.type===128){e=e.next;continue}let l=r[e.index],c=e.type;if(a&&n===0&&(l&&Qo(St(l),r),e.flags|=2),!Gd(e))if(c&8)zh(t,n,e.child,r,i,o,!1),Ko(n,t,s,i,l,e,o,r);else if(c&32){let d=Lh(e,r),u;for(;u=d();)Ko(n,t,s,i,u,e,o,r);Ko(n,t,s,i,l,e,o,r)}else c&16?e0(t,n,r,e,i,o):Ko(n,t,s,i,l,e,o,r);e=a?e.projectionNext:e.next}}function Xd(t,n,e,r,i,o){t.type===3?Gk(e,r,n,i,o):zh(e,r,t.firstChild,n,i,o,!1)}function Gk(t,n,e,r,i){let a=e[H].firstChild,s=a.next,l=St(e[a.index]),c=St(e[s.index]),d=s.index+1,u=e[d];if(n===1||n===0)r!==null&&(u&&u.hasChildNodes()?Ki(t,r,u,i,!0):(Ki(t,r,l,i,!0),Ki(t,r,c,i,!0)));else if(n===2){if(u||(u=document.createDocumentFragment(),e[d]=u),l&&l.parentNode===u)return;let p=l;for(;p!==null;){let m=p.nextSibling;if(u.appendChild(p),p===c)break;p=m}}}function qk(t,n,e){let r=n[Pe],i=Xx(t,e,n),o=e.parent||n[wt],a=Qx(o,e,n);e0(r,0,n,e,i,a)}function e0(t,n,e,r,i,o){let a=e[Tt],l=a[wt].projection[r.projection];if(Array.isArray(l))for(let c=0;c<l.length;c++){let d=l[c];Ko(n,t,e[_r],i,d,r,o,e)}else{let c=l,d=a[it];xx(r)&&(c.flags|=128),zh(t,n,c,d,i,o,!0)}}function Yk(t,n,e,r,i,o,a){let s=r[Hi],l=St(r);if(s!==l&&Ko(n,t,e,o,s,i,a),(r[Q]&4)===0)for(let c=Qe;c<r.length;c++){let d=r[c];Xd(d[H],d,t,n,o,s)}}function Kk(t,n,e,r,i){if(n)i?t.addClass(e,r):t.removeClass(e,r);else{let o=r.indexOf("-")===-1?void 0:Xn.DashCase;i==null?t.removeStyle(e,r,o):(typeof i=="string"&&i.endsWith("!important")&&(i=i.slice(0,-10),o|=Xn.Important),t.setStyle(e,r,i,o))}}function $h(t,n,e,r,i,o,a,s,l,c,d){let u=ze+r,p=u+i,m=Zk(u,p),g=typeof c=="function"?c():c;return m[H]={type:t,blueprint:m,template:e,queries:null,viewQuery:s,declTNode:n,data:m.slice().fill(null,u),bindingStartIndex:u,expandoStartIndex:p,hostBindingOpCodes:null,firstCreatePass:!0,firstUpdatePass:!0,staticViewQueries:!1,staticContentQueries:!1,preOrderHooks:null,preOrderCheckHooks:null,contentHooks:null,contentCheckHooks:null,viewHooks:null,viewCheckHooks:null,destroyHooks:null,cleanup:null,contentQueries:null,components:null,directiveRegistry:typeof o=="function"?o():o,pipeRegistry:typeof a=="function"?a():a,firstChild:null,schemas:l,consts:g,incompleteFirstPass:!1,ssrId:d}}function Zk(t,n){let e=[];for(let r=0;r<n;r++)e.push(r<t?null:Rt);return e}function Xk(t){let n=t.tView;return n===null||n.incompleteFirstPass?t.tView=$h(1,null,t.template,t.decls,t.vars,t.directiveDefs,t.pipeDefs,t.viewQuery,t.schemas,t.consts,t.id):n}function Wh(t,n,e,r,i,o,a,s,l,c,d){let u=n.blueprint.slice();return u[An]=i,u[Q]=r|4|128|8|64|1024,(c!==null||t&&t[Q]&2048)&&(u[Q]|=2048),dp(u),u[it]=u[Qr]=t,u[Xe]=e,u[Rn]=a||t&&t[Rn],u[Pe]=s||t&&t[Pe],u[_r]=l||t&&t[_r]||null,u[wt]=o,u[ps]=OM(),u[ji]=d,u[op]=c,u[Tt]=n.type==2?t[Tt]:u,u}function Qk(t,n,e){let r=nn(n,t),i=Xk(e),o=t[Rn].rendererFactory,a=Gh(t,Wh(t,i,null,t0(e),r,n,null,o.createRenderer(r,e),null,null,null));return t[n.index]=a}function t0(t){let n=16;return t.signals?n=4096:t.onPush&&(n=64),n}function n0(t,n,e,r){if(e===0)return-1;let i=n.length;for(let o=0;o<e;o++)n.push(r),t.blueprint.push(r),t.data.push(null);return i}function Gh(t,n){return t[Ho]?t[ip][vn]=n:t[Ho]=n,t[ip]=n,n}function _(t=1){r0(je(),$(),Cn()+t,!1)}function r0(t,n,e,r){if(!r)if((n[Q]&3)===3){let o=t.preOrderCheckHooks;o!==null&&Sd(n,o,e)}else{let o=t.preOrderHooks;o!==null&&Ed(n,o,0,e)}ti(e)}var Vs=(function(t){return t[t.None=0]="None",t[t.SignalBased=1]="SignalBased",t[t.HasDecoratorInputTransform=2]="HasDecoratorInputTransform",t})(Vs||{});function Xi(t,n,e,r){let i=O(null);try{let[o,a,s]=t.inputs[e],l=null;(a&Vs.SignalBased)!==0&&(l=n[o][Ze]),l!==null&&l.transformFn!==void 0?r=l.transformFn(r):s!==null&&(r=s.call(n,r)),t.setInput!==null?t.setInput(n,l,r,e,o):ox(n,l,o,r)}finally{O(i)}}function i0(t,n,e,r,i){let o=Cn(),a=r&2;try{ti(-1),a&&n.length>ze&&r0(t,n,ze,!1);let s=a?Ce.TemplateUpdateStart:Ce.TemplateCreateStart;Ne(s,i,e),e(r,i)}finally{ti(o);let s=a?Ce.TemplateUpdateEnd:Ce.TemplateCreateEnd;Ne(s,i,e)}}function Qd(t,n,e){iN(t,n,e),(e.flags&64)===64&&oN(t,n,e)}function js(t,n,e=nn){let r=n.localNames;if(r!==null){let i=n.index+1;for(let o=0;o<r.length;o+=2){let a=r[o+1],s=a===-1?e(n,t):t[a];t[i++]=s}}}function Jk(t,n,e,r){let o=r.get(Nx,kx)||e===Pn.ShadowDom||e===Pn.ExperimentalIsolatedShadowDom,a=t.selectRootElement(n,o);return eN(a),a}function eN(t){tN(t)}var tN=()=>null;function nN(t){return t==="class"?"className":t==="for"?"htmlFor":t==="formaction"?"formAction":t==="innerHtml"?"innerHTML":t==="readonly"?"readOnly":t==="tabindex"?"tabIndex":t}function o0(t,n,e,r,i,o){let a=n[H];if(Zh(t,a,n,e,r)){Cr(t)&&rN(n,t.index);return}t.type&3&&(e=nN(e)),a0(t,n,e,r,i,o)}function a0(t,n,e,r,i,o){if(t.type&3){let a=nn(t,n);r=o!=null?o(r,t.value||"",e):r,r=s0(e,a,r),i.setProperty(a,e,r)}else t.type&12}function s0(t,n,e){return t==="src"&&(n.tagName==="IMG"||n.tagName==="VIDEO")?e==null?"":an(e):e}function rN(t,n){let e=_n(n,t);e[Q]&16||(e[Q]|=64)}function iN(t,n,e){let r=e.directiveStart,i=e.directiveEnd;Cr(e)&&Qk(n,e,t.data[r+e.componentOffset]),t.firstCreatePass||Ad(e,n);let o=e.initialInputs;for(let a=r;a<i;a++){let s=t.data[a],l=Is(n,t,a,e);if(Qo(l,n),o!==null&&cN(n,a-r,l,s,e,o),Kn(s)){let c=_n(e.index,n);c[Xe]=Is(n,t,a,e)}}}function oN(t,n,e){let r=e.directiveStart,i=e.directiveEnd,o=e.index,a=t_();try{ti(o);for(let s=r;s<i;s++){let l=t.data[s],c=n[s];dd(s),(l.hostBindings!==null||l.hostVars!==0||l.hostAttrs!==null)&&aN(l,c)}}finally{ti(-1),dd(a)}}function aN(t,n){t.hostBindings!==null&&t.hostBindings(1,n)}function qh(t,n){let e=t.directiveRegistry,r=null;if(e)for(let i=0;i<e.length;i++){let o=e[i];qx(n,o.selectors,!1)&&(r??=[],Kn(o)?r.unshift(o):r.push(o))}return r}function sN(t,n,e,r,i,o){let a=nn(t,n);r=s0(e,a,r),lN(n[Pe],a,o,t.value,e,r,i)}function lN(t,n,e,r,i,o,a){if(o==null)a?.(o,r||"",i),t.removeAttribute(n,i,e);else{let s=a==null?vr(o):a(o,r||"",i);t.setAttribute(n,i,s,e)}}function cN(t,n,e,r,i,o){let a=o[n];if(a!==null)for(let s=0;s<a.length;s+=2){let l=a[s],c=a[s+1];Xi(r,e,l,c)}}function Yh(t,n,e,r,i){let o=ze+e,a=n[H],s=i(a,n,t,r,e);n[o]=s,Go(t,!0);let l=t.type===2;return l?(Hx(n[Pe],s,t),(Yy()===0||$o(t))&&Qo(s,n),Ky()):Qo(s,n),hd()&&(!l||!Gd(t))&&Hh(a,n,s,t),t}function Kh(t){let n=t;return yp()?_p():(n=n.parent,Go(n,!1)),n}function dN(t,n){let e=t[_r];if(!e)return;let r;try{r=e.get(rn,null)}catch{r=null}r?.(n)}function Zh(t,n,e,r,i){let o=t.inputs?.[r],a=t.hostDirectiveInputs?.[r],s=!1;if(a)for(let l=0;l<a.length;l+=2){let c=a[l],d=a[l+1],u=n.data[c];Xi(u,e[c],d,i),s=!0}if(o)for(let l of o){let c=e[l],d=n.data[l];Xi(d,c,r,i),s=!0}return s}function uN(t,n,e,r,i,o){let a=null,s=null,l=null,c=!1,d=t.directiveToIndex.get(r.type);if(typeof d=="number"?a=d:[a,s,l]=d,s!==null&&l!==null&&t.hostDirectiveInputs&&Object.hasOwn(t.hostDirectiveInputs,i)){let u=t.hostDirectiveInputs[i];for(let p=0;p<u.length;p+=2){let m=u[p];if(m>=s&&m<=l){let g=n.data[m],C=u[p+1];Xi(g,e[m],C,o),c=!0}else if(m>l)break}}return a!==null&&Object.hasOwn(r.inputs,i)&&(Xi(r,e[a],i,o),c=!0),c}function fN(t,n){let e=_n(n,t),r=e[H];mN(r,e);let i=e[An];i!==null&&e[ji]===null&&(e[ji]=Tx(i,e[_r])),Ne(Ce.ComponentStart);try{Xh(r,e,e[Xe])}finally{Ne(Ce.ComponentEnd,e[Xe])}}function mN(t,n){for(let e=n.length;e<t.blueprint.length;e++)n.push(t.blueprint[e])}function Xh(t,n,e){fd(n);try{let r=t.viewQuery;r!==null&&Kp(1,r,e);let i=t.template;i!==null&&i0(t,n,i,1,e),t.firstCreatePass&&(t.firstCreatePass=!1),n[Yn]?.finishViewCreation(t),t.staticContentQueries&&Ax(t,n),t.staticViewQueries&&Kp(2,t.viewQuery,e);let o=t.components;o!==null&&pN(n,o)}catch(r){throw t.firstCreatePass&&(t.incompleteFirstPass=!0,t.firstCreatePass=!1),r}finally{n[Q]&=-5,md()}}function pN(t,n){for(let e=0;e<n.length;e++)fN(t,n[e])}function Bs(t,n,e,r){let i=O(null);try{let o=n.tView,s=t[Q]&4096?4096:16,l=Wh(t,o,e,s,null,n,null,null,r?.injector??null,r?.embeddedViewInjector??null,r?.dehydratedView??null),c=t[n.index];l[Jr]=c;let d=t[Yn];return d!==null&&(l[Yn]=d.createEmbeddedView(o)),Xh(o,l,e),l}finally{O(i)}}function Jo(t,n){return!n||n.firstChild===null||xx(t)}function ks(t,n,e,r,i=!1){if(t.type===3){let o=t.firstChild,a=o.next,s=St(n[o.index]),l=St(n[a.index]),c=s;for(;c!==null&&(r.push(c),c!==l);)c=c.nextSibling;return r}for(;e!==null;){if(e.type===128){e=i?e.projectionNext:e.next;continue}let o=n[e.index];if(o!==null)if(yn(o)){let s=o[Hi];s!==o[An]&&r.push(St(o)),o[Q]&4||l0(o,r),r.push(s)}else r.push(St(o));let a=e.type;if(a&8)ks(t,n,e.child,r);else if(a&32){let s=Lh(e,n),l;for(;l=s();)r.push(l)}else if(a&16){let s=Jx(n,e);if(Array.isArray(s))r.push(...s);else{let l=br(n[Tt]);ks(l[H],l,s,r,!0)}}e=i?e.projectionNext:e.next}return r}function l0(t,n){for(let e=Qe;e<t.length;e++){let r=t[e],i=r[H].firstChild;i!==null&&ks(r[H],r,i,n)}}function c0(t){if(t[Ui]!==null){for(let n of t[Ui])n.impl.addSequence(n);t[Ui].length=0}}var d0=[];function hN(t){return t[tn]??gN(t)}function gN(t){let n=d0.pop()??Object.create(vN);return n.lView=t,n}function bN(t){t.lView[tn]!==t&&(t.lView=null,d0.push(t))}var vN=X(y({},Hr),{consumerIsAlwaysLive:!0,kind:"template",consumerMarkedDirty:t=>{Wi(t.lView)},consumerOnSignalRead(){this.lView[tn]=this}});function yN(t){let n=t[tn]??Object.create(_N);return n.lView=t,n}var _N=X(y({},Hr),{consumerIsAlwaysLive:!0,kind:"template",consumerMarkedDirty:t=>{let n=br(t.lView);for(;n&&!u0(n[H]);)n=br(n);n&&up(n)},consumerOnSignalRead(){this.lView[tn]=this}});function u0(t){return t.type!==2}function f0(t){if(t[gr]===null)return;let n=!0;for(;n;){let e=!1;for(let r of t[gr])if(r.dirty&&(e=!0,r.zone===null||Zone.current===r.zone?r.run():r.zone.run(()=>r.run()),t[gr]===null))return;n=e&&!!(t[Q]&8192)}}var xN=100;function m0(t,n=0){let r=t[Rn].rendererFactory,i=!1;i||r.begin?.();try{CN(t,n)}finally{i||r.end?.()}}function CN(t,n){let e=xp();try{os(!0),sh(t,n);let r=0;for(;gs(t);){if(r===xN)throw new S(103,!1);r++,sh(t,1)}}finally{os(e)}}function wN(t,n,e,r){if($i(n))return;let i=n[Q],o=!1,a=!1;fd(n);let s=!0,l=null,c=null;o||(u0(t)?(c=hN(n),l=dr(c)):sc()===null?(s=!1,c=yN(n),l=dr(c)):n[tn]&&(Wr(n[tn]),n[tn]=null));try{dp(n),Qy(t.bindingStartIndex),e!==null&&i0(t,n,e,2,r);let d=(i&3)===3;if(!o)if(d){let m=t.preOrderCheckHooks;m!==null&&Sd(n,m,null)}else{let m=t.preOrderHooks;m!==null&&Ed(n,m,0,null),Ap(n,0)}if(a||SN(n),f0(n),h0(n,0),t.contentQueries!==null&&Ax(t,n),!o)if(d){let m=t.contentCheckHooks;m!==null&&Sd(n,m)}else{let m=t.contentHooks;m!==null&&Ed(n,m,1),Ap(n,1)}DN(t,n);let u=t.components;u!==null&&b0(n,u,0);let p=t.viewQuery;if(p!==null&&Kp(2,p,r),!o)if(d){let m=t.viewCheckHooks;m!==null&&Sd(n,m)}else{let m=t.viewHooks;m!==null&&Ed(n,m,2),Ap(n,2)}if(t.firstUpdatePass===!0&&(t.firstUpdatePass=!1),n[nd]){for(let m of n[nd])m();n[nd]=null}o||(c0(n),n[Q]&=-73)}catch(d){p0(n,d,o)}finally{c!==null&&($r(c,l),s&&bN(c)),md()}}function p0(t,n,e){let r=!1,i=n,o=t,a=O(null);try{for(;o!==null;){if(yn(o)){o=o[it];continue}let s=o[zo];if(s)try{let l=t[Tt][Xe],c=l?.constructor,d={declarationInstance:l,declarationType:c,caughtBy:s},u=O(null);try{s(f_(i),d)}finally{O(u)}r=!0;break}catch(l){i=l}o=o[it]}}finally{O(a)}if(!r)throw e||Wi(t),i}function h0(t,n){for(let e=wx(t);e!==null;e=Sx(e))for(let r=Qe;r<e.length;r++){let i=e[r];g0(i,n)}}function SN(t){for(let n=wx(t);n!==null;n=Sx(n)){if(!(n[Q]&2))continue;let e=n[zi];for(let r=0;r<e.length;r++){let i=e[r];up(i)}}}function EN(t,n,e){Ne(Ce.ComponentStart);let r=_n(n,t);try{g0(r,e)}finally{Ne(Ce.ComponentEnd,r[Xe])}}function g0(t,n){ad(t)&&sh(t,n)}function sh(t,n){let r=t[H],i=t[Q],o=t[tn],a=!!(n===0&&i&16);if(a||=!!(i&64&&n===0),a||=!!(i&1024),a||=!!(o?.dirty&&Do(o)),a||=!1,o&&(o.dirty=!1),t[Q]&=-9217,a)wN(r,t,r.template,t[Xe]);else if(i&8192){let s=O(null);try{try{f0(t)}catch(c){p0(t,c,!1)}h0(t,1);let l=r.components;l!==null&&b0(t,l,1),c0(t)}finally{O(s)}}}function b0(t,n,e){for(let r=0;r<n.length;r++)EN(t,n[r],e)}function DN(t,n){let e=t.hostBindingOpCodes;if(e!==null)try{for(let r=0;r<e.length;r++){let i=e[r];if(i<0)ti(~i);else{let o=i,a=e[++r],s=e[++r];e_(a,o);let l=n[o];Ne(Ce.HostBindingsUpdateStart,l);try{s(2,l)}finally{Ne(Ce.HostBindingsUpdateEnd,l)}}}}finally{ti(-1)}}function Qh(t,n){let e=xp()?64:1088;for(t[Rn].changeDetectionScheduler?.notify(n);t;){t[Q]|=e;let r=br(t);if(Wo(t)&&!r)return t;t=r}return null}function v0(t,n,e,r){return[t,!0,0,n,null,r,null,e,null,null]}function y0(t,n){let e=Qe+n;if(e<t.length)return t[e]}function Us(t,n,e,r=!0){let i=n[H];if(IN(i,n,t,e),r){let a=ah(e,t),s=n[Pe],l=s.parentNode(t[Hi]);l!==null&&jk(i,t[wt],s,n,l,a)}let o=n[ji];o!==null&&o.firstChild!==null&&(o.firstChild=null)}function _0(t,n){let e=Ns(t,n);return e!==void 0&&Zd(e[H],e),e}function Ns(t,n){if(t.length<=Qe)return;let e=Qe+n,r=t[e];if(r){let i=r[Jr];i!==null&&i!==t&&Uh(i,r),n>0&&(t[e-1][vn]=r[vn]);let o=fs(t,Qe+n);Vk(r[H],r);let a=o[Yn];a!==null&&a.detachView(o[H]),r[it]=null,r[vn]=null,r[Q]&=-129}return r}function IN(t,n,e,r){let i=Qe+r,o=e.length;r>0&&(e[i-1][vn]=n),r<o-Qe?(n[vn]=e[i],Qm(e,Qe+r,n)):(e.push(n),n[vn]=null),n[it]=e;let a=n[Jr];a!==null&&e!==a&&x0(a,n);let s=n[Yn];s!==null&&s.insertView(t),sd(n),n[Q]|=128}function x0(t,n){let e=t[zi],r=n[it];if(xr(r))t[Q]|=2;else{let i=r[it][Tt];n[Tt]!==i&&(t[Q]|=2)}e===null?t[zi]=[n]:e.push(n)}var ii=class{_lView;_cdRefInjectingView;_appRef=null;_attachedToViewContainer=!1;exhaustive;get rootNodes(){let n=this._lView,e=n[H];return ks(e,n,e.firstChild,[])}constructor(n,e){this._lView=n,this._cdRefInjectingView=e}get context(){return this._lView[Xe]}set context(n){this._lView[Xe]=n}get destroyed(){return $i(this._lView)}destroy(){if(this._appRef)this._appRef.detachView(this);else if(this._attachedToViewContainer){let n=this._lView[it];if(yn(n)){let e=n[hs],r=e?e.indexOf(this):-1;r>-1&&(Ns(n,r),fs(e,r))}this._attachedToViewContainer=!1}Zd(this._lView[H],this._lView)}onDestroy(n){ld(this._lView,n)}markForCheck(){Qh(this._cdRefInjectingView||this._lView,4)}detach(){this._lView[Q]&=-129}reattach(){sd(this._lView),this._lView[Q]|=128}detectChanges(){this._lView[Q]|=1024,m0(this._lView)}checkNoChanges(){}attachToViewContainerRef(){if(this._appRef)throw new S(902,!1);this._attachedToViewContainer=!0}detachFromAppRef(){this._appRef=null;let n=Wo(this._lView),e=this._lView[Jr];e!==null&&!n&&Uh(e,this._lView),Zx(this._lView[H],this._lView)}attachToAppRef(n){if(this._attachedToViewContainer)throw new S(902,!1);this._appRef=n;let e=Wo(this._lView),r=this._lView[Jr];r!==null&&!e&&x0(r,this._lView),sd(this._lView)}};var sn=(()=>{class t{_declarationLView;_declarationTContainer;elementRef;static __NG_ELEMENT_ID__=MN;constructor(e,r,i){this._declarationLView=e,this._declarationTContainer=r,this.elementRef=i}get ssrId(){return this._declarationTContainer.tView?.ssrId||null}createEmbeddedView(e,r){return this.createEmbeddedViewImpl(e,r)}createEmbeddedViewImpl(e,r,i){let o=Bs(this._declarationLView,this._declarationTContainer,e,{embeddedViewInjector:r,dehydratedView:i});return new ii(o)}}return t})();function MN(){return Jd(ft(),$())}function Jd(t,n){return t.type&4?new sn(n,t,na(t,n)):null}function ra(t,n,e,r,i){let o=t.data[n];if(o===null)o=kN(t,n,e,r,i),Jy()&&(o.flags|=32);else if(o.type&64){o.type=e,o.value=r,o.attrs=i;let a=Zy();o.injectorIndex=a===null?-1:a.injectorIndex}return Go(o,!0),o}function kN(t,n,e,r,i){let o=vp(),a=yp(),s=a?o:o&&o.parent,l=t.data[n]=TN(t,s,e,n,r,i);return NN(t,l,o,a),l}function NN(t,n,e,r){t.firstChild===null&&(t.firstChild=n),e!==null&&(r?e.child==null&&n.parent!==null&&(e.child=n):e.next===null&&(e.next=n,n.prev=e))}function TN(t,n,e,r,i,o){let a=n?n.injectorIndex:-1,s=0;return hp()&&(s|=128),{type:e,index:r,insertBeforeIndex:null,injectorIndex:a,directiveStart:-1,directiveEnd:-1,directiveStylingLast:-1,componentOffset:-1,controlDirectiveIndex:-1,customControlIndex:-1,propertyBindings:null,flags:s,providerIndexes:0,value:i,namespace:Dp(),attrs:o,mergedAttrs:null,localNames:null,initialInputs:null,inputs:null,hostDirectiveInputs:null,outputs:null,hostDirectiveOutputs:null,directiveToIndex:null,tView:null,next:null,prev:null,projectionNext:null,child:null,parent:n,projection:null,styles:null,stylesWithoutHost:null,residualStyles:void 0,classes:null,classesWithoutHost:null,residualClasses:void 0,classBindings:0,styleBindings:0}}function AN(t){let n=t[ap]??[],r=t[it][Pe],i=[];for(let o of n)o.data[Mx]!==void 0?i.push(o):RN(o,r);t[ap]=i}function RN(t,n){let e=0,r=t.firstChild;if(r){let i=t.data[Ix];for(;e<i;){let o=r.nextSibling;Ux(n,r,!1),r=o,e++}}}var ON=()=>null,FN=()=>null;function Rd(t,n){return ON(t,n)}function C0(t,n,e){return FN(t,n,e)}var w0=class{},st=class{},Te=class{destroyNode=null;static __NG_ELEMENT_ID__=()=>PN()};function PN(){let t=$(),n=ft(),e=_n(n.index,t);return(xr(e)?e:t)[Pe]}var S0=(()=>{class t{static \u0275prov=re({token:t,providedIn:"root",factory:()=>null})}return t})();function E0(t){return t.debugInfo?.className||t.type.name||null}var Id={},Od=class{injector;parentInjector;constructor(n,e){this.injector=n,this.parentInjector=e}get(n,e,r){let i=this.injector.get(n,Id,r);return i!==Id||e===Id?i:this.parentInjector.get(n,e,r)}};function D0(t,n,e){return t[n]=e}function ln(t,n,e){if(e===Rt)return!1;let r=t[n];return Object.is(r,e)?!1:(t[n]=e,!0)}function Jh(t,n,e,r){let i=ln(t,n,e);return ln(t,n+1,r)||i}function LN(t,n,e,r,i){let o=Jh(t,n,e,r);return ln(t,n+2,i)||o}function Es(t,n,e){return function r(i){let o=r.__ngNativeEl__;o!==void 0&&PM(i,o);let a=Cr(t)?_n(t.index,n):n;Qh(a,5);let s=n[Xe],l=L_(n,s,e,i),c=r.__ngNextListenerFn__;for(;c;)l=L_(n,s,c,i)&&l,c=c.__ngNextListenerFn__;return l}}function L_(t,n,e,r){let i=O(null);try{return Ne(Ce.OutputStart,n,e),e(r)!==!1}catch(o){return dN(t,o),!1}finally{Ne(Ce.OutputEnd,n,e),O(i)}}function VN(t,n,e,r,i,o,a,s){let l=$o(t),c=!1,d=null;if(!r&&l&&(d=BN(n,e,o,t.index)),d!==null){let u=d.__ngLastListenerFn__||d;u.__ngNextListenerFn__=a,d.__ngLastListenerFn__=a,c=!0}else{let u=nn(t,e),p=r?r(u):u;VM(e,p,o,s),r||(s.__ngNativeEl__=u);let m=i.listen(p,o,s);if(!jN(o)){let g=r?C=>r(St(C[t.index])):t.index;I0(g,n,e,o,s,m,!1)}}return c}function jN(t){return t.startsWith("animation")||t.startsWith("transition")}function BN(t,n,e,r){let i=t.cleanup;if(i!=null)for(let o=0;o<i.length-1;o+=2){let a=i[o];if(a===e&&i[o+1]===r){let s=n[Uo],l=i[o+2];return s&&s.length>l?s[l]:null}typeof a=="string"&&(o+=2)}return null}function I0(t,n,e,r,i,o,a){let s=n.firstCreatePass?mp(n):null,l=fp(e),c=l.length;l.push(i,o),s&&s.push(r,t,c,(c+1)*(a?-1:1))}function V_(t,n,e,r,i){let o=null,a=null,s=null,l=!1,c=t.directiveToIndex.get(e.type);if(typeof c=="number"?o=c:[o,a,s]=c,a!==null&&s!==null&&t.hostDirectiveOutputs&&Object.hasOwn(t.hostDirectiveOutputs,r)){let d=t.hostDirectiveOutputs[r];for(let u=0;u<d.length;u+=2){let p=d[u];if(p>=a&&p<=s)l=!0,Fd(t,n,p,d[u+1],r,i);else if(p>s)break}}return Object.hasOwn(e.outputs,r)&&(l=!0,Fd(t,n,o,r,r,i)),l}function Fd(t,n,e,r,i,o){let a=n[e],s=n[H],c=s.data[e].outputs[r],u=a[c].subscribe(o);I0(t.index,s,n,i,o,u,!0)}function Je(){UN()}function UN(){let t=$(),n=je(),e=ft();if(n.firstCreatePass&&zN(n,e),e.controlDirectiveIndex===-1)return;kr("NgSignalForms");let r=t[e.controlDirectiveIndex];n.data[e.controlDirectiveIndex].controlDef.create(r,new Pd(t,n,e))}function et(){HN()}function HN(){let t=$(),n=je(),e=Gi();if(e.controlDirectiveIndex===-1)return;let r=n.data[e.controlDirectiveIndex].controlDef,i=t[e.controlDirectiveIndex];r.update(i,new Pd(t,n,e))}var Pd=class{lView;tView;tNode;hasPassThrough;constructor(n,e,r){this.lView=n,this.tView=e,this.tNode=r,this.hasPassThrough=!!(r.flags&4096)}get customControl(){return this.tNode.customControlIndex!==-1?this.lView[this.tNode.customControlIndex]:void 0}get nativeElement(){return nn(this.tNode,this.lView)}get descriptor(){return`<${this.tNode.value}>`}listenToCustomControlOutput(n,e){let r=this.tView.data[this.tNode.customControlIndex];V_(this.tNode,this.lView,r,n,Es(this.tNode,this.lView,e))}listenToCustomControlModel(n){let e=this.tNode.flags&1024?"valueChange":"checkedChange",r=this.tView.data[this.tNode.customControlIndex];V_(this.tNode,this.lView,r,e,Es(this.tNode,this.lView,n))}setInputOnDirectives(n,e,r){let i=this.tNode.inputs?.[n],o=this.tNode.hostDirectiveInputs?.[n];if(!i&&!o)return!1;let a=!1;if(i)for(let s of i){if(s===this.tNode.controlDirectiveIndex)continue;let l=this.lView[s],c=this.tView.data[s];(!r||r(B_(l,c,n)))&&(Xi(c,l,n,e),a=!0)}if(o)for(let s=0;s<o.length;s+=2){let l=o[s];if(l===this.tNode.controlDirectiveIndex)continue;let c=this.lView[l],d=o[s+1],u=this.tView.data[l];(!r||r(B_(c,u,n)))&&(Xi(u,c,d,e),a=!0)}return a}setCustomControlModelInput(n){let e=this.tView.data[this.tNode.customControlIndex],r=this.tNode.flags&1024?"value":"checked";uN(this.tNode,this.tView,this.lView,e,r,n)}customControlHasInput(n){if(this.tNode.customControlIndex===-1)return!1;let e=this.tView.data[this.tNode.customControlIndex];return(e.signalFormsInputPresence??=this._buildCustomControlInputCache(e))[n]===!0}_buildCustomControlInputCache(n){let e={};for(let r in n.inputs)e[r]=!0;if(n.hostDirectives!==null){let r=[...n.hostDirectives];for(;r.length>0;){let i=r.shift();if(typeof i!="function"){for(let a in i.inputs)e[i.inputs[a]]=!0;let o=j_(i.directive);o!==null&&r.push(...o);continue}for(let o of i()){if(typeof o=="function")continue;if(o.inputs)for(let s=0;s<o.inputs.length;s+=2){let l=o.inputs[s+1]||o.inputs[s];e[l]=!0}let a=j_(o.directive);a!==null&&r.push(...a)}}}return e}};function j_(t){return typeof t=="function"&&"\u0275dir"in t?t.\u0275dir.hostDirectives??null:null}function B_(t,n,e){if(!n.inputs||!Object.hasOwn(n.inputs,e))return;let[r,i]=n.inputs[e];if((i&Vs.SignalBased)!==0){let a=t[r][Ze];return a.value===Wd?void 0:a.value}return t[r]}function zN(t,n,e){for(let i=n.directiveStart;i<n.directiveEnd;i++)if(t.data[i].controlDef){n.controlDirectiveIndex=i;break}if(n.controlDirectiveIndex===-1)return;let r=t.data[n.controlDirectiveIndex].controlDef;if(r.passThroughInput&&(n.inputs?.[r.passThroughInput]?.length??0)>1){n.flags|=4096;return}$N(t,n)}function $N(t,n){for(let e=n.directiveStart;e<n.directiveEnd;e++){let r=t.data[e];if(!(n.directiveToIndex&&!n.directiveToIndex.has(r.type))){if(U_(r,"value")){n.flags|=1024,n.customControlIndex=e;return}if(U_(r,"checked")){n.flags|=2048,n.customControlIndex=e;return}}}if(n.hostDirectiveInputs!==null&&n.hostDirectiveOutputs!==null&&n.directiveToIndex!==null){let e=(r,i)=>{let o=n.hostDirectiveInputs[r],a=n.hostDirectiveOutputs[r+"Change"];if(!o||!a)return!1;for(let s=0;s<o.length;s+=2){let l=o[s];for(let c=0;c<a.length;c+=2){let d=a[c];if(l===d)for(let u of n.directiveToIndex.values()){if(!Array.isArray(u))continue;let[p,m,g]=u;if(l>=m&&l<=g)return n.flags|=i,n.customControlIndex=p,!0}}}return!1};if(e("value",1024)||e("checked",2048))return}}function U_(t,n){return WN(t,n)&&GN(t,n+"Change")}function WN(t,n){return n in t.inputs}function GN(t,n){return n in t.outputs}var lh=Symbol("BINDING");var Ji=new v("");function Ld(t,n,e){let r=e?t.styles:null,i=e?t.classes:null,o=0;if(n!==null)for(let a=0;a<n.length;a++){let s=n[a];if(typeof s=="number")o=s;else if(o==1)i=Yc(i,s);else if(o==2){let l=s,c=n[++a];r=Yc(r,l+": "+c+";")}}e?t.styles=r:t.stylesWithoutHost=r,e?t.classes=i:t.classesWithoutHost=i}function R(t,n=0){let e=$();if(e===null)return P(t,n);let r=ft();return bx(r,e,Ct(t),n)}function M0(t,n,e,r,i){let o=r===null?null:{"":-1},a=i(t,e);if(a!==null){let s=a,l=null,c=null;for(let d of a)if(d.resolveHostDirectives!==null){[s,l,c]=d.resolveHostDirectives(a);break}KN(t,n,e,s,o,l,c)}o!==null&&r!==null&&qN(e,r,o)}function qN(t,n,e){let r=t.localNames=[];for(let i=0;i<n.length;i+=2){let o=e[n[i+1]];if(o==null)throw new S(-301,!1);r.push(n[i],o)}}function YN(t,n,e){n.componentOffset=e,(t.components??=[]).push(n.index)}function KN(t,n,e,r,i,o,a){let s=r.length,l=null;for(let p=0;p<s;p++){let m=r[p];l===null&&Kn(m)&&(l=m,YN(t,e,p)),Wp(Ad(e,n),t,m.type)}tT(e,t.data.length,s),l?.viewProvidersResolver&&l.viewProvidersResolver(l);for(let p=0;p<s;p++){let m=r[p];m.providersResolver&&m.providersResolver(m)}let c=!1,d=!1,u=n0(t,n,s,null);s>0&&(e.directiveToIndex=new Map);for(let p=0;p<s;p++){let m=r[p];if(e.mergedAttrs=Xo(e.mergedAttrs,m.hostAttrs),XN(t,e,n,u,m),eT(u,m,i),a!==null&&a.has(m)){let[C,E]=a.get(m);e.directiveToIndex.set(m.type,[u,C+e.directiveStart,E+e.directiveStart])}else(o===null||!o.has(m))&&e.directiveToIndex.set(m.type,u);m.contentQueries!==null&&(e.flags|=4),(m.hostBindings!==null||m.hostAttrs!==null||m.hostVars!==0)&&(e.flags|=64);let g=m.type.prototype;!c&&(g.ngOnChanges||g.ngOnInit||g.ngDoCheck)&&((t.preOrderHooks??=[]).push(e.index),c=!0),!d&&(g.ngOnChanges||g.ngDoCheck)&&((t.preOrderCheckHooks??=[]).push(e.index),d=!0),u++}ZN(t,e,o)}function ZN(t,n,e){for(let r=n.directiveStart;r<n.directiveEnd;r++){let i=t.data[r];if(e===null||!e.has(i))H_(0,n,i,r),H_(1,n,i,r),$_(n,r,!1);else{let o=e.get(i);z_(0,n,o,r),z_(1,n,o,r),$_(n,r,!0)}}}function H_(t,n,e,r){let i=t===0?e.inputs:e.outputs;for(let o in i)if(Object.hasOwn(i,o)){let a;t===0?a=n.inputs??={}:a=n.outputs??={},a[o]??=[],a[o].push(r),k0(n,o)}}function z_(t,n,e,r){let i=t===0?e.inputs:e.outputs;for(let o in i)if(Object.hasOwn(i,o)){let a=i[o],s;t===0?s=n.hostDirectiveInputs??={}:s=n.hostDirectiveOutputs??={},s[a]??=[],s[a].push(r,o),k0(n,a)}}function k0(t,n){n==="class"?t.flags|=8:n==="style"&&(t.flags|=16)}function $_(t,n,e){let{attrs:r,inputs:i,hostDirectiveInputs:o}=t;if(r===null||!e&&i===null||e&&o===null||Ph(t)){t.initialInputs??=[],t.initialInputs.push(null);return}let a=null,s=0;for(;s<r.length;){let l=r[s];if(l===0){s+=4;continue}else if(l===5){s+=2;continue}else if(typeof l=="number")break;if(!e&&Object.hasOwn(i,l)){let c=i[l];for(let d of c)if(d===n){a??=[],a.push(l,r[s+1]);break}}else if(e&&Object.hasOwn(o,l)){let c=o[l];for(let d=0;d<c.length;d+=2)if(c[d]===n){a??=[],a.push(c[d+1],r[s+1]);break}}s+=2}t.initialInputs??=[],t.initialInputs.push(a)}function XN(t,n,e,r,i){t.data[r]=i;let o=i.factory||(i.factory=Kr(i.type,!0)),a=new Zi(o,Kn(i),R,null);t.blueprint[r]=a,e[r]=a,QN(t,n,r,n0(t,e,i.hostVars,Rt),i)}function QN(t,n,e,r,i){let o=i.hostBindings;if(o){let a=t.hostBindingOpCodes;a===null&&(a=t.hostBindingOpCodes=[]);let s=~n.index;JN(a)!=s&&a.push(s),a.push(e,r,o)}}function JN(t){let n=t.length;for(;n>0;){let e=t[--n];if(typeof e=="number"&&e<0)return e}return 0}function eT(t,n,e){if(e){if(n.exportAs)for(let r=0;r<n.exportAs.length;r++)e[n.exportAs[r]]=t;Kn(n)&&(e[""]=t)}}function tT(t,n,e){t.flags|=1,t.directiveStart=n,t.directiveEnd=n+e,t.providerIndexes=n}function eg(t,n,e,r,i,o,a,s){let l=n[H],c=l.consts,d=xn(c,a),u=ra(l,t,e,r,d);return o&&M0(l,n,u,xn(c,s),i),u.mergedAttrs=Xo(u.mergedAttrs,u.attrs),u.attrs!==null&&Ld(u,u.attrs,!1),u.mergedAttrs!==null&&Ld(u,u.mergedAttrs,!0),l.queries!==null&&l.queries.elementStart(l,u),u}function tg(t,n){lx(t,n),sp(n)&&t.queries.elementEnd(n)}function nT(t,n,e,r,i,o){let a=n.consts,s=xn(a,i),l=ra(n,t,e,r,s);if(l.mergedAttrs=Xo(l.mergedAttrs,l.attrs),o!=null){let c=xn(a,o);l.localNames=[];for(let d=0;d<c.length;d+=2)l.localNames.push(c[d],-1)}return l.attrs!==null&&Ld(l,l.attrs,!1),l.mergedAttrs!==null&&Ld(l,l.mergedAttrs,!0),n.queries!==null&&n.queries.elementStart(n,l),l}var N0=typeof ShadowRoot<"u",rT=typeof Document<"u";function iT(t){return Object.keys(t).map(n=>{let[e,r,i]=t[n],o={propName:e,templateName:n,isSignal:(r&Vs.SignalBased)!==0};return i&&(o.transform=i),o})}function oT(t){return Object.keys(t).map(n=>({propName:t[n],templateName:n}))}function aT(t,n,e){let r=n instanceof Re?n:n?.injector;return r&&t.getStandaloneInjector!==null&&(r=t.getStandaloneInjector(r)||r),r?new Od(e,r):e}function sT(t){let n=t.get(st,null);if(n===null)throw new S(407,!1);let e=t.get(S0,null),r=t.get(Gn,null),i=t.get(Ln,null,{optional:!0});return{rendererFactory:n,sanitizer:e,changeDetectionScheduler:r,ngReflect:!1,tracingService:i}}function lT(t,n,e){let r=T0(t);return jx(n,r,r==="svg"?Li:r==="math"?rd:e)}function cT(t){if((t&&"localName"in t&&typeof t.localName=="string"?t.localName:t?.tagName)?.toLowerCase()==="script")throw new S(905,!1)}function T0(t){return(t.selectors[0][0]||"div").toLowerCase()}var ea=class{componentDef;ngModule;selector;componentType;ngContentSelectors;isBoundToModule;cachedInputs=null;cachedOutputs=null;get inputs(){return this.cachedInputs??=iT(this.componentDef.inputs),this.cachedInputs}get outputs(){return this.cachedOutputs??=oT(this.componentDef.outputs),this.cachedOutputs}constructor(n,e){this.componentDef=n,this.ngModule=e,this.componentType=n.type,this.selector=kk(n.selectors),this.ngContentSelectors=n.ngContentSelectors??[],this.isBoundToModule=!!e}create(n,e,r,i,o,a,s,l){Ne(Ce.DynamicComponentStart);let c=O(null);try{let d=this.componentDef,u=aT(d,i||this.ngModule,n),p=sT(u),m=p.tracingService;return m&&m.componentCreate?m.componentCreate(E0(d),()=>this.createComponentRef(p,u,e,r,o,a,s,l)):this.createComponentRef(p,u,e,r,o,a,s,l)}finally{O(c)}}createComponentRef(n,e,r,i,o,a,s,l){let c=this.componentDef,d=dT(i,c,a,o,l),u=n.rendererFactory.createRenderer(null,c),p=i?Jk(u,i,c.encapsulation,e):lT(c,u,s??null);cT(p);let m=e.get(Ji,null),g=uT(p,()=>e.get(K,null)??Dx());m&&m.addHost(g);let C=a?.some(W_)||o?.some(oe=>typeof oe!="function"&&oe.bindings.some(W_)),E=Wh(null,d,null,512|t0(c),null,null,n,u,e,null,Tx(p,e,!0));m&&N0&&g instanceof ShadowRoot&&ld(E,()=>{m.removeHost(g)}),E[ze]=p,fd(E);let Y=null;try{let oe=eg(ze,E,2,"#host",()=>d.directiveRegistry,!0,0);Hx(u,p,oe),Qo(p,E),Qd(d,E,oe),Mh(d,oe,E),tg(d,oe),r!==void 0&&mT(oe,this.ngContentSelectors,r),Y=_n(oe.index,E),E[Xe]=Y[Xe],Xh(d,E,null)}catch(oe){throw Y!==null&&qp(Y),qp(E),oe}finally{Ne(Ce.DynamicComponentEnd),md()}return new Vd(this.componentType,E,!!C)}};function dT(t,n,e,r,i){let o=t?["ng-version","22.2.4"]:Nk(n.selectors[0]),a=null,s=null,l=0;if(e)for(let u of e)l+=u[lh].requiredVars,u.create&&(u.targetIdx=0,(a??=[]).push(u)),u.update&&(u.targetIdx=0,(s??=[]).push(u));if(r)for(let u=0;u<r.length;u++){let p=r[u];if(typeof p!="function")for(let m of p.bindings){l+=m[lh].requiredVars;let g=u+1;m.create&&(m.targetIdx=g,(a??=[]).push(m)),m.update&&(m.targetIdx=g,(s??=[]).push(m))}}let c=[n];if(r)for(let u of r){let p=typeof u=="function"?u:u.type,m=Zc(p);c.push(m)}return $h(0,null,fT(a,s),1,l,c,null,null,null,[o],null)}function uT(t,n){let e=t.getRootNode?.();return rT&&e instanceof Document?e.head:e&&N0&&e instanceof ShadowRoot?e:n().head}function fT(t,n){return!t&&!n?null:e=>{if(e&1&&t)for(let r of t)r.create();if(e&2&&n)for(let r of n)r.update()}}function W_(t){let n=t[lh].kind;return n==="input"||n==="twoWay"}var Vd=class extends w0{_rootLView;_hasInputBindings;instance;hostView;changeDetectorRef;componentType;location;previousInputValues=null;_tNode;constructor(n,e,r){super(),this._rootLView=e,this._hasInputBindings=r,this._tNode=id(e[H],ze),this.location=na(this._tNode,e),this.instance=_n(this._tNode.index,e)[Xe],this.hostView=this.changeDetectorRef=new ii(e,void 0),this.componentType=n}setInput(n,e){this._hasInputBindings;let r=this._tNode;if(this.previousInputValues??=new Map,this.previousInputValues.has(n)&&Object.is(this.previousInputValues.get(n),e))return;let i=this._rootLView,o=Zh(r,i[H],i,n,e);this.previousInputValues.set(n,e);let a=_n(r.index,i);Qh(a,1)}get injector(){return new Sr(this._tNode,this._rootLView)}destroy(){this.hostView.destroy()}onDestroy(n){this.hostView.onDestroy(n)}};function mT(t,n,e){let r=t.projection=[];for(let i=0;i<n.length;i++){let o=e[i];r.push(o!=null&&o.length?Array.from(o):null)}}var Ot=(()=>{class t{static __NG_ELEMENT_ID__=pT}return t})();function pT(){let t=ft();return A0(t,$())}var ch=class t extends Ot{_lContainer;_hostTNode;_hostLView;constructor(n,e,r){super(),this._lContainer=n,this._hostTNode=e,this._hostLView=r}get element(){return na(this._hostTNode,this._hostLView)}get injector(){return new Sr(this._hostTNode,this._hostLView)}get parentInjector(){let n=Eh(this._hostTNode,this._hostLView);if(ux(n)){let e=Nd(n,this._hostLView),r=kd(n),i=e[H].data[r+8];return new Sr(i,e)}else return new Sr(null,this._hostLView)}clear(){for(;this.length>0;)this.remove(this.length-1)}get(n){let e=G_(this._lContainer);return e!==null&&e[n]||null}get length(){return this._lContainer.length-Qe}createEmbeddedView(n,e,r){let i,o,a;typeof r=="number"?i=r:r!=null&&(i=r.index,o=r.injector,a=r.onError);let s=Rd(this._lContainer,n.ssrId),l=n.createEmbeddedViewImpl(e||{},o,s);return a&&(l._lView[zo]=a),this.insertImpl(l,i,Jo(this._hostTNode,s)),l}createComponent(n,e,r,i,o,a,s){let l,c,d=e||{};l=d.index,r=d.injector,i=d.projectableNodes,o=d.environmentInjector||d.ngModuleRef,a=d.directives,s=d.bindings,c=d.onError;let u=new ea(Zr(n)),p=r||this.parentInjector;if(!o&&u.ngModule==null){let oe=this.parentInjector.get(Re,null);oe&&(o=oe)}let m=Zr(u.componentType??{}),g=Rd(this._lContainer,m?.id??null),C=g?.firstChild??null,E=u.create(p,i,C,o,a,s,this._getHostElementNamespace());return c&&(E.hostView._lView[zo]=c),this.insertImpl(E.hostView,l,Jo(this._hostTNode,g)),E}_getHostElementNamespace(){if(this._hostTNode.type&2){let n=this._hostTNode.parent??this._hostLView[wt];return n!==null&&n.type&2&&typeof n.value=="string"&&n.value.toLowerCase()==="foreignobject"?null:n?.namespace??null}return this._hostTNode.namespace}insert(n,e){return this.insertImpl(n,e,!0)}insertImpl(n,e,r){let i=n._lView;if($y(i)){let s=this.indexOf(n);if(s!==-1)this.detach(s);else{let l=i[it],c=new t(l,l[wt],l[it]);c.detach(c.indexOf(n))}}let o=this._adjustIndex(e),a=this._lContainer;return Us(a,i,o,r),n.attachToViewContainerRef(),Qm(Fp(a),o,n),n}move(n,e){return this.insert(n,e)}indexOf(n){let e=G_(this._lContainer);return e!==null?e.indexOf(n):-1}remove(n){let e=this._adjustIndex(n,-1),r=Ns(this._lContainer,e);r&&(fs(Fp(this._lContainer),e),Zd(r[H],r))}detach(n){let e=this._adjustIndex(n,-1),r=Ns(this._lContainer,e);return r&&fs(Fp(this._lContainer),e)!=null?new ii(r):null}_adjustIndex(n,e=0){return n??this.length+e}};function G_(t){return t[hs]}function Fp(t){return t[hs]||(t[hs]=[])}function A0(t,n){let e,r=n[t.index];return yn(r)?e=r:(e=v0(r,n,null,t),n[t.index]=e,Gh(n,e)),gT(e,n,t,r),new ch(e,t,n)}function hT(t,n){let e=t[Pe],r=e.createComment(""),i=nn(n,t),o=e.parentNode(i);return Ki(e,o,r,e.nextSibling(i),!1),r}var gT=yT,bT=()=>!1;function vT(t,n,e){return bT(t,n,e)}function yT(t,n,e,r){if(t[Hi])return;let i;e.type&8?i=St(r):i=hT(n,e),t[Hi]=i}var dh=class t{queryList;matches=null;constructor(n){this.queryList=n}clone(){return new t(this.queryList)}setDirty(){this.queryList.setDirty()}},uh=class t{queries;constructor(n=[]){this.queries=n}createEmbeddedView(n){let e=n.queries;if(e!==null){let r=n.contentQueries!==null?n.contentQueries[0]:e.length,i=[];for(let o=0;o<r;o++){let a=e.getByIndex(o),s=this.queries[a.indexInDeclarationView];i.push(s.clone())}return new t(i)}return null}insertView(n){this.dirtyQueriesWithMatches(n)}detachView(n){this.dirtyQueriesWithMatches(n)}finishViewCreation(n){this.dirtyQueriesWithMatches(n)}dirtyQueriesWithMatches(n){for(let e=0;e<this.queries.length;e++)rg(n,e).matches!==null&&this.queries[e].setDirty()}},jd=class{flags;read;predicate;constructor(n,e,r=null){this.flags=e,this.read=r,typeof n=="string"?this.predicate=ST(n):this.predicate=n}},fh=class t{queries;constructor(n=[]){this.queries=n}elementStart(n,e){for(let r=0;r<this.queries.length;r++)this.queries[r].elementStart(n,e)}elementEnd(n){for(let e=0;e<this.queries.length;e++)this.queries[e].elementEnd(n)}embeddedTView(n){let e=null;for(let r=0;r<this.length;r++){let i=e!==null?e.length:0,o=this.getByIndex(r).embeddedTView(n,i);o&&(o.indexInDeclarationView=r,e!==null?e.push(o):e=[o])}return e!==null?new t(e):null}template(n,e){for(let r=0;r<this.queries.length;r++)this.queries[r].template(n,e)}getByIndex(n){return this.queries[n]}get length(){return this.queries.length}track(n){this.queries.push(n)}},mh=class t{metadata;matches=null;indexInDeclarationView=-1;crossesNgTemplate=!1;_declarationNodeIndex;_appliesToNextNode=!0;constructor(n,e=-1){this.metadata=n,this._declarationNodeIndex=e}elementStart(n,e){this.isApplyingToNode(e)&&this.matchTNode(n,e)}elementEnd(n){this._declarationNodeIndex===n.index&&(this._appliesToNextNode=!1)}template(n,e){this.elementStart(n,e)}embeddedTView(n,e){return this.isApplyingToNode(n)?(this.crossesNgTemplate=!0,this.addMatch(-n.index,e),new t(this.metadata)):null}isApplyingToNode(n){if(this._appliesToNextNode&&(this.metadata.flags&1)!==1){let e=this._declarationNodeIndex,r=n.parent;for(;r!==null&&r.type&8&&r.index!==e;)r=r.parent;return e===(r!==null?r.index:-1)}return this._appliesToNextNode}matchTNode(n,e){let r=this.metadata.predicate;if(Array.isArray(r))for(let i=0;i<r.length;i++){let o=r[i];this.matchTNodeWithReadOption(n,e,_T(e,o)),this.matchTNodeWithReadOption(n,e,Dd(e,n,o,!1,!1))}else r===sn?e.type&4&&this.matchTNodeWithReadOption(n,e,-1):this.matchTNodeWithReadOption(n,e,Dd(e,n,r,!1,!1))}matchTNodeWithReadOption(n,e,r){if(r!==null){let i=this.metadata.read;if(i!==null)if(i===V||i===Ot||i===pe||i===sn&&e.type&4)this.addMatch(e.index,-2);else{let o=Dd(e,n,i,!1,!1);o!==null&&this.addMatch(e.index,o)}else this.addMatch(e.index,r)}}addMatch(n,e){this.matches===null?this.matches=[n,e]:this.matches.push(n,e)}};function _T(t,n){let e=t.localNames;if(e!==null){for(let r=0;r<e.length;r+=2)if(e[r]===n)return e[r+1]}return null}function xT(t,n){return t.type&11?na(t,n):t.type&4?Jd(t,n):null}function CT(t,n,e,r){return e===-1?xT(n,t):e===-2?wT(t,n,r):Is(t,t[H],e,n)}function wT(t,n,e){if(e===V)return na(n,t);if(e===sn)return Jd(n,t);if(e===Ot)return A0(n,t);if(e===pe)return new Sr(n,t)}function R0(t,n,e,r){let i=n[Yn].queries[r];if(i.matches===null){let o=t.data,a=e.matches,s=[];for(let l=0;a!==null&&l<a.length;l+=2){let c=a[l];if(c<0)s.push(null);else{let d=o[c];s.push(CT(n,d,a[l+1],e.metadata.read))}}i.matches=s}return i.matches}function ph(t,n,e,r){let i=t.queries.getByIndex(e),o=i.matches;if(o!==null){let a=R0(t,n,i,e);for(let s=0;s<o.length;s+=2){let l=o[s];if(l>0)r.push(a[s/2]);else{let c=o[s+1],d=n[-l];for(let u=Qe;u<d.length;u++){let p=d[u];p[Jr]===p[it]&&ph(p[H],p,c,r)}if(d[zi]!==null){let u=d[zi];for(let p=0;p<u.length;p++){let m=u[p];ph(m[H],m,c,r)}}}}}return r}function ng(t,n){return t[Yn].queries[n].queryList}function O0(t,n,e){let r=new Er((e&4)===4);return qy(t,n,r,r.destroy),(n[Yn]??=new uh).queries.push(new dh(r))-1}function F0(t,n,e){let r=je();return r.firstCreatePass&&(L0(r,new jd(t,n,e),-1),(n&2)===2&&(r.staticViewQueries=!0)),O0(r,$(),n)}function P0(t,n,e,r){let i=je();if(i.firstCreatePass){let o=ft();L0(i,new jd(n,e,r),o.index),ET(i,t),(e&2)===2&&(i.staticContentQueries=!0)}return O0(i,$(),e)}function ST(t){return t.split(",").map(n=>n.trim())}function L0(t,n,e){t.queries===null&&(t.queries=new fh),t.queries.track(new mh(n,e))}function ET(t,n){let e=t.contentQueries||(t.contentQueries=[]),r=e.length?e[e.length-1]:-1;n!==r&&e.push(t.queries.length-1,n)}function rg(t,n){return t.queries.getByIndex(n)}function V0(t,n){let e=t[H],r=rg(e,n);return r.crossesNgTemplate?ph(e,t,n,[]):R0(e,t,r,n)}function j0(t,n,e){let r,i=qa(()=>{r._dirtyCounter();let o=DT(r,t);if(n&&o===void 0)throw new S(-951,!1);return o});return r=i[Ze],r._dirtyCounter=Z(0),r._flatValue=void 0,i}function ig(t){return j0(!0,!1,t)}function og(t){return j0(!0,!0,t)}function B0(t,n){let e=t[Ze];e._lView=$(),e._queryIndex=n,e._queryList=ng(e._lView,n),e._queryList.onDirty(()=>e._dirtyCounter.update(r=>r+1))}function DT(t,n){let e=t._lView,r=t._queryIndex;if(e===void 0||r===void 0||e[Q]&4)return n?void 0:Nt;let i=ng(e,r),o=V0(e,r);return i.reset(o,_x),n?i.first:i._changesDetected||t._flatValue===void 0?t._flatValue=i.toArray():t._flatValue}function Jn(t){return!!t&&typeof t.then=="function"}function eu(t){return!!t&&typeof t.subscribe=="function"}var Qn=class{},tu=class{};var Bd=class extends Qn{ngModuleType;_parent;_bootstrapComponents=[];_r3Injector;instance;destroyCbs=[];constructor(n,e,r,i=!0){super(),this.ngModuleType=n,this._parent=e;let o=Dy(n);this._bootstrapComponents=vk(o.bootstrap),this._r3Injector=Ip(n,e,[{provide:Qn,useValue:this},...r],ls(n),new Set(["environment"])),i&&this.resolveInjectorInitializers()}resolveInjectorInitializers(){this._r3Injector.resolveInjectorInitializers(),this.instance=this._r3Injector.get(this.ngModuleType)}get injector(){return this._r3Injector}destroy(){let n=this._r3Injector;!n.destroyed&&n.destroy(),this.destroyCbs.forEach(e=>e()),this.destroyCbs=null}onDestroy(n){this.destroyCbs.push(n)}},Ud=class extends tu{moduleType;constructor(n){super(),this.moduleType=n}create(n){return new Bd(this.moduleType,n,[])}};var Ts=class extends Qn{injector;instance=null;constructor(n){super();let e=new Pi([...n.providers,{provide:Qn,useValue:this}],n.parent||Bo(),n.debugName,new Set(["environment"]));this.injector=e,n.runEnvironmentInitializers&&e.resolveInjectorInitializers()}destroy(){this.injector.destroy()}onDestroy(n){this.injector.onDestroy(n)}};function Hs(t,n,e=null){return new Ts({providers:t,parent:n,debugName:e,runEnvironmentInitializers:!0}).injector}var IT=(()=>{class t{_injector;cachedInjectors=new Map;constructor(e){this._injector=e}getOrCreateStandaloneInjector(e){if(!e.standalone)return null;if(!this.cachedInjectors.has(e)){let r=tp(!1,e.type),i=r.length>0?Hs([r],this._injector,""):null;this.cachedInjectors.set(e,i)}return this.cachedInjectors.get(e)}ngOnDestroy(){try{for(let e of this.cachedInjectors.values())e!==null&&e.destroy()}finally{this.cachedInjectors.clear()}}static \u0275prov=re({token:t,providedIn:"environment",factory:()=>new t(P(Re))})}return t})();function k(t){return Os(()=>{let n=U0(t),e=X(y({},n),{decls:t.decls,vars:t.vars,template:t.template,consts:t.consts||null,ngContentSelectors:t.ngContentSelectors,onPush:t.changeDetection!==Dh.Eager,directiveDefs:null,pipeDefs:null,dependencies:n.standalone&&t.dependencies||null,getStandaloneInjector:n.standalone?i=>i.get(IT).getOrCreateStandaloneInjector(e):null,getExternalStyles:null,signals:t.signals??!1,data:t.data||{},encapsulation:t.encapsulation||Pn.Emulated,styles:t.styles||Nt,_:null,schemas:t.schemas||null,tView:null,id:""});n.standalone&&kr("NgStandalone"),H0(e);let r=t.dependencies;return e.directiveDefs=q_(r,MT),e.pipeDefs=q_(r,Iy),e.id=TT(e),e})}function MT(t){return Zr(t)||Zc(t)}function j(t){return Os(()=>({type:t.type,bootstrap:t.bootstrap||Nt,declarations:t.declarations||Nt,imports:t.imports||Nt,exports:t.exports||Nt,transitiveCompileScopes:null,schemas:t.schemas||null,id:t.id||null}))}function kT(t,n){if(t==null)return Xr;let e={};for(let r in t)if(Object.hasOwn(t,r)){let i=t[r],o,a,s,l;Array.isArray(i)?(s=i[0],o=i[1],a=i[2]??o,l=i[3]||null):(o=i,a=i,s=Vs.None,l=null),e[o]=[r,s,l],n[o]=a}return e}function NT(t){if(t==null)return Xr;let n={};for(let e in t)Object.hasOwn(t,e)&&(n[t[e]]=e);return n}function I(t){return Os(()=>{let n=U0(t);return H0(n),n})}function ia(t){return{type:t.type,name:t.name,factory:null,pure:t.pure!==!1,standalone:t.standalone??!0,onDestroy:t.type.prototype.ngOnDestroy||null}}function U0(t){let n={};return{type:t.type,providersResolver:null,viewProvidersResolver:null,factory:null,hostBindings:t.hostBindings||null,hostVars:t.hostVars||0,hostAttrs:t.hostAttrs||null,contentQueries:t.contentQueries||null,declaredInputs:n,inputConfig:t.inputs||Xr,exportAs:t.exportAs||null,standalone:t.standalone??!0,signals:t.signals===!0,selectors:t.selectors||Nt,viewQuery:t.viewQuery||null,features:t.features||null,setInput:null,resolveHostDirectives:null,hostDirectives:null,controlDef:null,signalFormsInputPresence:null,inputs:kT(t.inputs,n),outputs:NT(t.outputs),debugInfo:null}}function H0(t){t.features?.forEach(n=>n(t))}function q_(t,n){return t?()=>{let e=typeof t=="function"?t():t,r=[];for(let i of e){let o=n(i);o!==null&&r.push(o)}return r}:null}function TT(t){let n=0,e=typeof t.consts=="function"?"":t.consts,r=[t.selectors,t.ngContentSelectors,t.hostVars,t.hostAttrs,e,t.vars,t.decls,t.encapsulation,t.standalone,t.signals,t.exportAs,JSON.stringify(t.inputs),JSON.stringify(t.outputs),Object.getOwnPropertyNames(t.type.prototype),!!t.contentQueries,!!t.viewQuery];for(let o of r.join("|"))n=Math.imul(31,n)+o.charCodeAt(0)<<0;return n+=2147483648,"c"+n}var z0=new v("");var ag=(()=>{class t{resolve;reject;initialized=!1;done=!1;donePromise=new Promise((e,r)=>{this.resolve=e,this.reject=r});appInits=f(z0,{optional:!0})??[];injector=f(pe);constructor(){}runInitializers(){if(this.initialized)return;let e=[];for(let i of this.appInits){let o=ut(this.injector,i);if(Jn(o))e.push(o);else if(eu(o)){let a=new Promise((s,l)=>{o.subscribe({complete:s,error:l})});e.push(a)}}let r=()=>{this.done=!0,this.resolve()};Promise.all(e).then(()=>{r()}).catch(i=>{this.reject(i)}),e.length===0&&r(),this.initialized=!0}static \u0275fac=function(r){return new(r||t)};static \u0275prov=M({token:t,factory:t.\u0275fac})}return t})();function nu(t){return n=>{n.controlDef={create:(e,r)=>{e?.\u0275ngControlCreate(r)},update:(e,r)=>{e?.\u0275ngControlUpdate?.(r)},passThroughInput:t}}}function AT(t){return Object.getPrototypeOf(t.prototype).constructor}function Be(t){let n=AT(t.type),e=!0,r=[t];for(;n&&n!==Function.prototype&&n!==Object.prototype;){let i,o=Object.hasOwn(n,ds)?n[ds]:void 0,a=Object.hasOwn(n,us)?n[us]:void 0;if(Kn(t))i=o??a;else{if(o)throw new S(903,!1);i=a}if(i){if(e){r.push(i);let l=t;l.inputs=Pp(t.inputs),l.declaredInputs=Pp(t.declaredInputs),l.outputs=Pp(t.outputs);let c=i.hostBindings;c&&LT(t,c);let d=i.viewQuery,u=i.contentQueries;if(d&&FT(t,d),u&&PT(t,u),RT(t,i),Ey(t.outputs,i.outputs),Kn(i)&&i.data.animation){let p=t.data;p.animation=(p.animation||[]).concat(i.data.animation)}}let s=i.features;if(s)for(let l=0;l<s.length;l++){let c=s[l];c&&c.ngInherit&&c(t),c===Be&&(e=!1)}}n=Object.getPrototypeOf(n)}OT(r)}function RT(t,n){for(let e in n.inputs){if(!Object.hasOwn(n.inputs,e)||Object.hasOwn(t.inputs,e))continue;let r=n.inputs[e];r!==void 0&&(t.inputs[e]=r,t.declaredInputs[e]=n.declaredInputs[e])}}function OT(t){let n=0,e=null;for(let r=t.length-1;r>=0;r--){let i=t[r];i.hostVars=n+=i.hostVars,i.hostAttrs=Xo(i.hostAttrs,e=Xo(e,i.hostAttrs))}}function Pp(t){return t===Xr?{}:t===Nt?[]:t}function FT(t,n){let e=t.viewQuery;e?t.viewQuery=(r,i)=>{n(r,i),e(r,i)}:t.viewQuery=n}function PT(t,n){let e=t.contentQueries;e?t.contentQueries=(r,i,o)=>{n(r,i,o),e(r,i,o)}:t.contentQueries=n}function LT(t,n){let e=t.hostBindings;e?t.hostBindings=(r,i)=>{n(r,i),e(r,i)}:t.hostBindings=n}function $0(t,n,e,r,i,o,a,s){if(e.firstCreatePass){t.mergedAttrs=Xo(t.mergedAttrs,t.attrs);let d=t.tView=$h(2,t,i,o,a,e.directiveRegistry,e.pipeRegistry,null,e.schemas,e.consts,null);e.queries!==null&&(e.queries.template(e,t),d.queries=e.queries.embeddedTView(t))}s&&(t.flags|=s),Go(t,!1);let l=jT(e,n,t,r);hd()&&Hh(e,n,l,t),Qo(l,n);let c=v0(l,n,l,t);n[r+ze]=c,Gh(n,c),vT(c,t,n)}function VT(t,n,e,r,i,o,a,s,l,c,d){let u=e+ze,p;return n.firstCreatePass?(p=ra(n,u,4,a||null,s||null),cd()&&M0(n,t,p,xn(n.consts,c),qh),lx(n,p)):p=n.data[u],$0(p,t,n,e,r,i,o,l),$o(p)&&Qd(n,t,p),c!=null&&js(t,p,d),p}function As(t,n,e,r,i,o,a,s,l,c,d){let u=e+ze,p;if(n.firstCreatePass){if(p=ra(n,u,4,a||null,s||null),c!=null){let m=xn(n.consts,c);p.localNames=[];for(let g=0;g<m.length;g+=2)p.localNames.push(m[g],-1)}}else p=n.data[u];return $0(p,t,n,e,r,i,o,l),c!=null&&js(t,p,d),p}function cn(t,n,e,r,i,o,a,s){let l=$(),c=je(),d=xn(c.consts,o);return VT(l,c,t,n,e,r,i,d,void 0,a,s),cn}var jT=BT;function BT(t,n,e,r){return ys(!0),n[Pe].createComment("")}var ru=(()=>{class t{log(e){console.log(e)}warn(e){console.warn(e)}static \u0275fac=function(r){return new(r||t)};static \u0275prov=re({token:t,factory:t.\u0275fac,providedIn:"platform"})}return t})();var sg=new v("");var zs=new v("");function W0(){cm(t=>{let n="";throw new S(-600,n)})}var UT=10;var dn=(()=>{class t{_runningTick=!1;_destroyed=!1;_destroyListeners=[];_views=[];internalErrorHandler=f(rn);afterRenderManager=f(Kd);zonelessEnabled=f(xs);rootEffectScheduler=f(vd);dirtyFlags=0;tracingSnapshot=null;allTestViews=new Set;autoDetectTestViews=new Set;includeAllTestViews=!1;afterTick=new D;get allViews(){return[...(this.includeAllTestViews?this.allTestViews:this.autoDetectTestViews).keys(),...this._views]}get destroyed(){return this._destroyed}componentTypes=[];components=[];internalPendingTask=f(wr);get isStable(){return this.internalPendingTask.hasPendingTasksObservable.pipe(ce(e=>!e))}constructor(){f(Ln,{optional:!0})}whenStable(){let e;return new Promise(r=>{e=this.isStable.subscribe({next:i=>{i&&r()}})}).finally(()=>{e.unsubscribe()})}_injector=f(Re);_rendererFactory=null;get injector(){return this._injector}bootstrap(e,r){return this.bootstrapImpl(e,r)}bootstrapImpl(e,r,i=pe.NULL){return this._injector.get(A).run(()=>{if(Ne(Ce.BootstrapComponentStart),!this._injector.get(ag).done){let Y="";throw new S(405,Y)}let s=Zr(e),l=this._injector.get(Qn),c=new ea(s,l);this.componentTypes.push(e);let{hostElement:d,directives:u,bindings:p}=HT(r),m=d||c.selector,g=c.create(i,[],m,l.injector,u,p),C=g.location.nativeElement,E=g.injector.get(sg,null);return E?.registerApplication(C),g.onDestroy(()=>{this.detachView(g.hostView),Ds(this.components,g),E?.unregisterApplication(C)}),this._loadComponent(g),Ne(Ce.BootstrapComponentEnd,g),g})}tick(){this.zonelessEnabled||(this.dirtyFlags|=1),this._tick()}_tick(){Ne(Ce.ChangeDetectionStart),this.tracingSnapshot!==null?this.tracingSnapshot.run(Yd.CHANGE_DETECTION,this.tickImpl):this.tickImpl()}tickImpl=()=>{if(this._runningTick)throw Ne(Ce.ChangeDetectionEnd),new S(101,!1);let e=O(null);try{this._runningTick=!0,this.synchronize()}finally{this._runningTick=!1,this.tracingSnapshot?.dispose(),this.tracingSnapshot=null,O(e),this.afterTick.next(),Ne(Ce.ChangeDetectionEnd)}};synchronize(){this._rendererFactory===null&&!this._injector.destroyed&&(this._rendererFactory=this._injector.get(st,null,{optional:!0}));let e=0;for(;this.dirtyFlags!==0&&e++<UT;){Ne(Ce.ChangeDetectionSyncStart);try{this.synchronizeOnce()}finally{Ne(Ce.ChangeDetectionSyncEnd)}}}synchronizeOnce(){this.dirtyFlags&16&&(this.dirtyFlags&=-17,this.rootEffectScheduler.flush());let e=!1;if(this.dirtyFlags&7){let r=!!(this.dirtyFlags&1);this.dirtyFlags&=-8,this.dirtyFlags|=8;for(let{_lView:i}of this.allViews){if(!r&&!gs(i))continue;let o=r&&!this.zonelessEnabled?0:1;m0(i,o),e=!0}if(this.dirtyFlags&=-5,this.syncDirtyFlagsWithViews(),this.dirtyFlags&23)return}e||(this._rendererFactory?.begin?.(),this._rendererFactory?.end?.()),this.dirtyFlags&8&&(this.dirtyFlags&=-9,this.afterRenderManager.execute()),this.syncDirtyFlagsWithViews()}syncDirtyFlagsWithViews(){if(this.allViews.some(({_lView:e})=>gs(e))){this.dirtyFlags|=2;return}else this.dirtyFlags&=-8}attachView(e){let r=e;this._views.push(r),r.attachToAppRef(this)}detachView(e){let r=e;Ds(this._views,r),r.detachFromAppRef()}_loadComponent(e){this.attachView(e.hostView);try{this.tick()}catch(i){this.internalErrorHandler(i)}this.components.push(e),this._injector.get(zs,[]).forEach(i=>i(e))}ngOnDestroy(){if(!this._destroyed)try{this._destroyListeners.forEach(e=>e()),this._views.slice().forEach(e=>e.destroy())}finally{this._destroyed=!0,this._views=[],this._destroyListeners=[]}}onDestroy(e){return this._destroyListeners.push(e),()=>Ds(this._destroyListeners,e)}destroy(){if(this._destroyed)throw new S(406,!1);let e=this._injector;e.destroy&&!e.destroyed&&e.destroy()}get viewCount(){return this._views.length}static \u0275fac=function(r){return new(r||t)};static \u0275prov=M({token:t,factory:t.\u0275fac})}return t})();function HT(t){return t===void 0||typeof t=="string"||t instanceof Element?{hostElement:t}:t}function Ds(t,n){let e=t.indexOf(n);e>-1&&t.splice(e,1)}function ve(t,n,e,r){let i=$(),o=ei();if(ln(i,o,n)){let a=je(),s=Gi();sN(s,i,t,n,e,r)}return ve}var hh=class{destroy(n){}updateValue(n,e){}swap(n,e){let r=Math.min(n,e),i=Math.max(n,e),o=this.detach(i);if(i-r>1){let a=this.detach(r);this.attach(r,o),this.attach(i,a)}else this.attach(r,o)}move(n,e){this.attach(e,this.detach(n))}};function Lp(t,n,e,r,i){return t===e&&Object.is(n,r)?1:Object.is(i(t,n),i(e,r))?-1:0}function zT(t,n,e,r){let i,o,a=0,s=t.length-1,l=void 0;if(Array.isArray(n)){O(r);let c=n.length-1;for(O(null);a<=s&&a<=c;){let d=t.at(a),u=n[a],p=Lp(a,d,a,u,e);if(p!==0){p<0&&t.updateValue(a,u),a++;continue}let m=t.at(s),g=n[c],C=Lp(s,m,c,g,e);if(C!==0){C<0&&t.updateValue(s,g),s--,c--;continue}let E=e(a,d),Y=e(s,m),oe=e(a,u);if(Object.is(oe,Y)){let nt=e(c,g);Object.is(nt,E)?(t.swap(a,s),t.updateValue(s,g),c--,s--):t.move(s,a),t.updateValue(a,u),a++;continue}if(i??=new Hd,o??=K_(t,a,s,e),gh(t,i,a,oe))t.updateValue(a,u),a++,s++;else if(o.has(oe))i.set(E,t.detach(a)),s--;else{let nt=t.create(a,n[a]);t.attach(a,nt),a++,s++}}for(;a<=c;)Y_(t,i,e,a,n[a]),a++}else if(n!=null){O(r);let c=n[Symbol.iterator]();O(null);let d=c.next();for(;!d.done&&a<=s;){let u=t.at(a),p=d.value,m=Lp(a,u,a,p,e);if(m!==0)m<0&&t.updateValue(a,p),a++,d=c.next();else{i??=new Hd,o??=K_(t,a,s,e);let g=e(a,p);if(gh(t,i,a,g))t.updateValue(a,p),a++,s++,d=c.next();else if(!o.has(g))t.attach(a,t.create(a,p)),a++,s++,d=c.next();else{let C=e(a,u);i.set(C,t.detach(a)),s--}}}for(;!d.done;)Y_(t,i,e,t.length,d.value),d=c.next()}for(;a<=s;)t.destroy(t.detach(s--));i?.forEach(c=>{t.destroy(c)})}function gh(t,n,e,r){return n!==void 0&&n.has(r)?(t.attach(e,n.get(r)),n.delete(r),!0):!1}function Y_(t,n,e,r,i){if(gh(t,n,r,e(r,i)))t.updateValue(r,i);else{let o=t.create(r,i);t.attach(r,o)}}function K_(t,n,e,r){let i=new Set;for(let o=n;o<=e;o++)i.add(r(o,t.at(o)));return i}var Hd=class{kvMap=new Map;_vMap=void 0;has(n){return this.kvMap.has(n)}delete(n){if(!this.has(n))return!1;let e=this.kvMap.get(n);return this._vMap!==void 0&&this._vMap.has(e)?(this.kvMap.set(n,this._vMap.get(e)),this._vMap.delete(e)):this.kvMap.delete(n),!0}get(n){return this.kvMap.get(n)}set(n,e){if(this.kvMap.has(n)){let r=this.kvMap.get(n);this._vMap===void 0&&(this._vMap=new Map);let i=this._vMap;for(;i.has(r);)r=i.get(r);i.set(r,e)}else this.kvMap.set(n,e)}forEach(n){for(let[e,r]of this.kvMap)if(n(r,e),this._vMap!==void 0){let i=this._vMap;for(;i.has(r);)r=i.get(r),n(r,e)}}};function B(t,n,e,r,i,o,a,s){kr("NgControlFlow");let l=$(),c=je(),d=xn(c.consts,o);return As(l,c,t,n,e,r,i,d,256,a,s),lg}function lg(t,n,e,r,i,o,a,s){return kr("NgControlFlow"),$T(t,n,e,r,i,o,a,s),lg}function $T(t,n,e,r,i,o,a,s){let l=$(),c=je(),d=xn(c.consts,o);As(l,c,t,n,e,r,i,d,512,a,s)}function U(t,n){kr("NgControlFlow");let e=$(),r=ei(),i=e[r]!==Rt?e[r]:-1,o=i!==-1?zd(e,ze+i):void 0,a=0;if(ln(e,r,t)){let s=O(null);try{if(o!==void 0&&_0(o,a),t!==-1){let l=ze+t,c=zd(e,l),d=_h(e[H],l),u=C0(c,d,e),p=Bs(e,d,n,{dehydratedView:u});Us(c,p,a,Jo(d,u))}}finally{O(s)}}else if(o!==void 0){let s=y0(o,a);s!==void 0&&(s[Xe]=n)}}var bh=class{lContainer;$implicit;$index;constructor(n,e,r){this.lContainer=n,this.$implicit=e,this.$index=r}get $count(){return this.lContainer.length-Qe}};function cg(t){return t}function $s(t,n){return n}var vh=class{hasEmptyBlock;trackByFn;liveCollection;constructor(n,e,r){this.hasEmptyBlock=n,this.trackByFn=e,this.liveCollection=r}};function er(t,n,e,r,i,o,a,s,l,c,d,u,p){kr("NgControlFlow");let m=$(),g=je(),C=l!==void 0,E=$(),Y=s?a.bind(E[Tt][Xe]):a,oe=new vh(C,Y);E[ze+t]=oe,As(m,g,t+1,n,e,r,i,xn(g.consts,o),256),C&&As(m,g,t+2,l,c,d,u,xn(g.consts,p),512)}var yh=class extends hh{lContainer;hostLView;templateTNode;operationsCounter=void 0;needsIndexUpdate=!1;constructor(n,e,r){super(),this.lContainer=n,this.hostLView=e,this.templateTNode=r}get length(){return this.lContainer.length-Qe}at(n){return this.getLView(n)[Xe].$implicit}attach(n,e){let r=e[ji];this.needsIndexUpdate||=n!==this.length,Us(this.lContainer,e,n,Jo(this.templateTNode,r)),WT(this.lContainer,n)}detach(n){return this.needsIndexUpdate||=n!==this.length-1,GT(this.lContainer,n),qT(this.lContainer,n)}create(n,e){let r=Rd(this.lContainer,this.templateTNode.tView.ssrId);return Bs(this.hostLView,this.templateTNode,new bh(this.lContainer,e,n),{dehydratedView:r})}destroy(n){Zd(n[H],n)}updateValue(n,e){this.getLView(n)[Xe].$implicit=e}reset(){this.needsIndexUpdate=!1}updateIndexes(){if(this.needsIndexUpdate)for(let n=0;n<this.length;n++)this.getLView(n)[Xe].$index=n}getLView(n){return YT(this.lContainer,n)}};function tr(t){let n=O(null),e=Cn();try{let r=$(),i=r[H],o=r[e],a=e+1,s=zd(r,a);if(o.liveCollection===void 0){let c=_h(i,a);o.liveCollection=new yh(s,r,c)}else o.liveCollection.reset();let l=o.liveCollection;if(zT(l,t,o.trackByFn,n),l.updateIndexes(),o.hasEmptyBlock){let c=ei(),d=l.length===0;if(ln(r,c,d)){let u=e+2,p=zd(r,u);if(d){let m=_h(i,u),g=C0(p,m,r),C=Bs(r,m,void 0,{dehydratedView:g});Us(p,C,0,Jo(m,g))}else i.firstUpdatePass&&AN(p),_0(p,0)}}}finally{O(n)}}function zd(t,n){return t[n]}function WT(t,n){if(t.length<=Qe)return;let e=Qe+n,r=t[e];r&&Lk(r)}function GT(t,n){if(t.length<=Qe)return;let e=Qe+n,r=t[e];r&&Pk(r)}function qT(t,n){return Ns(t,n)}function YT(t,n){return y0(t,n)}function _h(t,n){return id(t,n)}function he(t,n,e){let r=$(),i=ei();if(ln(r,i,n)){let o=je(),a=Gi();o0(a,r,t,n,r[Pe],e)}return he}function xh(t,n,e,r,i){Zh(n,t,e,i?"class":"style",r)}function b(t,n,e,r){let i=$(),o=i[H],a=t+ze,s=o.firstCreatePass?eg(a,i,2,n,qh,cd(),e,r):o.data[a];if(Cr(s)){let l=i[Rn].tracingService;if(l&&l.componentCreate){let c=o.data[s.directiveStart+s.componentOffset];return l.componentCreate(E0(c),()=>(Z_(t,n,i,s,r),b))}}return Z_(t,n,i,s,r),b}function Z_(t,n,e,r,i){if(Yh(r,e,t,n,G0),$o(r)){let o=e[H];Qd(o,e,r),Mh(o,r,e)}i!=null&&js(e,r)}function h(){let t=je(),n=ft(),e=Kh(n);return t.firstCreatePass&&tg(t,e),gp(e)&&bp(),pp(),e.classesWithoutHost!=null&&vM(e)&&xh(t,e,$(),e.classesWithoutHost,!0),e.stylesWithoutHost!=null&&yM(e)&&xh(t,e,$(),e.stylesWithoutHost,!1),h}function ye(t,n,e,r){return b(t,n,e,r),h(),ye}function We(t,n,e,r){let i=$(),o=i[H],a=t+ze,s=o.firstCreatePass?nT(a,o,2,n,e,r):o.data[a];return Yh(s,i,t,n,G0),r!=null&&js(i,s),We}function Ke(){let t=ft(),n=Kh(t);return gp(n)&&bp(),pp(),Ke}function wn(t,n,e,r){return We(t,n,e,r),Ke(),wn}var G0=(t,n,e,r,i)=>(ys(!0),jx(n[Pe],r,Dp()));function iu(t,n,e){let r=$(),i=r[H],o=t+ze,a=i.firstCreatePass?eg(o,r,8,"ng-container",qh,cd(),n,e):i.data[o];if(Yh(a,r,t,"ng-container",KT),$o(a)){let s=r[H];Qd(s,r,a),Mh(s,a,r)}return e!=null&&js(r,a),iu}function ou(){let t=je(),n=ft(),e=Kh(n);return t.firstCreatePass&&tg(t,e),ou}var KT=(t,n,e,r,i)=>(ys(!0),uk(n[Pe],""));function qt(){return $()}function Vn(t,n,e){let r=$(),i=ei();if(ln(r,i,n)){let o=je(),a=Gi();a0(a,r,t,n,r[Pe],e)}return Vn}var ws=void 0;function ZT(t){let n=Math.floor(Math.abs(t)),e=t.toString().replace(/^[^.]*\.?/,"").length;return n===1&&e===0?1:5}var XT=["en",[["a","p"],["AM","PM"]],[["AM","PM"]],[["S","M","T","W","T","F","S"],["Sun","Mon","Tue","Wed","Thu","Fri","Sat"],["Sunday","Monday","Tuesday","Wednesday","Thursday","Friday","Saturday"],["Su","Mo","Tu","We","Th","Fr","Sa"]],ws,[["J","F","M","A","M","J","J","A","S","O","N","D"],["Jan","Feb","Mar","Apr","May","Jun","Jul","Aug","Sep","Oct","Nov","Dec"],["January","February","March","April","May","June","July","August","September","October","November","December"]],ws,[["B","A"],["BC","AD"],["Before Christ","Anno Domini"]],0,[6,0],["M/d/yy","MMM d, y","MMMM d, y","EEEE, MMMM d, y"],["h:mm\u202Fa","h:mm:ss\u202Fa","h:mm:ss\u202Fa z","h:mm:ss\u202Fa zzzz"],["{1}, {0}",ws,ws,ws],[".",",",";","%","+","-","E","\xD7","\u2030","\u221E","NaN",":"],["#,##0.###","#,##0%","\xA4#,##0.00","#E0"],"USD","$","US Dollar",{},"ltr",ZT],Vp=Object.create(null);function un(t){let n=QT(t),e=X_(n);if(e)return e;let r=n.split("-")[0];if(e=X_(r),e)return e;if(r==="en")return XT;throw new S(701,!1)}function X_(t){if(!(t in Vp)){let n=bn.ng&&bn.ng.common&&bn.ng.common.locales&&bn.ng.common.locales[t];return n!==void 0&&(Vp[t]=n),n}return Vp[t]}var lt={LocaleId:0,DayPeriodsFormat:1,DayPeriodsStandalone:2,DaysFormat:3,DaysStandalone:4,MonthsFormat:5,MonthsStandalone:6,Eras:7,FirstDayOfWeek:8,WeekendRange:9,DateFormat:10,TimeFormat:11,DateTimeFormat:12,NumberSymbols:13,NumberFormats:14,CurrencyCode:15,CurrencySymbol:16,CurrencyName:17,Currencies:18,Directionality:19,PluralCase:20,ExtraData:21};function QT(t){return t.toLowerCase().replace(/_/g,"-")}var Ws="en-US";var JT=Ws;function q0(t){typeof t=="string"&&(JT=t.toLowerCase().replace(/_/g,"-"))}function ge(t,n,e){let r=$(),i=je(),o=ft();return Y0(i,r,r[Pe],o,t,n,e),ge}function Y0(t,n,e,r,i,o,a){let s=!0,l=null;if((r.type&3||a)&&(l??=Es(r,n,o),VN(r,t,n,a,e,i,o,l)&&(s=!1)),s){let c=r.outputs?.[i],d=r.hostDirectiveOutputs?.[i];if(d&&d.length)for(let u=0;u<d.length;u+=2){let p=d[u],m=d[u+1];l??=Es(r,n,o),Fd(r,n,p,m,i,l)}if(c&&c.length)for(let u of c)l??=Es(r,n,o),Fd(r,n,u,i,i,l)}}function z(t=1){return a_(t)}function eA(t,n){let e=null,r=Sk(t);for(let i=0;i<n.length;i++){let o=n[i];if(o==="*"){e=i;continue}if(r===null?qx(t,o,!0):Ik(r,o))return i}return e}function De(t){let n=$()[Tt][wt];if(!n.projection){let e=t?t.length:1,r=n.projection=Ry(e,null),i=r.slice(),o=n.child;for(;o!==null;){if(o.type!==128){let a=t?eA(o,t):0;a!==null&&(i[a]?i[a].projectionNext=o:r[a]=o,i[a]=o)}o=o.next}}}function q(t,n=0,e,r,i,o){let a=$(),s=je(),l=r?t+1:null;l!==null&&As(a,s,l,r,i,o,null,e);let c=ra(s,ze+t,16,null,e||null);c.projection===null&&(c.projection=n),_p();let u=!a[ji]||hp();a[Tt][wt].projection[c.projection]===null&&l!==null?tA(a,s,l):u&&!Gd(c)&&qk(s,a,c)}function tA(t,n,e){let r=ze+e,i=n.data[r],o=t[r],a=Rd(o,i.tView.ssrId),s=Bs(t,i,void 0,{dehydratedView:a});Us(o,s,0,Jo(i,a))}function Et(t,n,e,r){return P0(t,n,e,r),Et}function Dt(t,n,e){return F0(t,n,e),Dt}function J(t){let n=$(),e=je(),r=ud();vs(r+1);let i=rg(e,r);if(t.dirty&&zy(n)===((i.metadata.flags&2)===2)){if(i.matches===null)t.reset([]);else{let o=V0(n,r);t.reset(o,_x),t.notifyOnChanges()}return!0}return!1}function ee(){return ng($(),ud())}function au(t,n,e,r,i){return B0(n,P0(t,e,r,i)),au}function su(t,n,e,r){return B0(t,F0(n,e,r)),su}function lu(t=1){vs(ud()+t)}function mt(t){let n=Xy();return od(n,ze+t)}function wd(t,n){return t<<17|n<<2}function Qi(t){return t>>17&32767}function nA(t){return(t&2)==2}function rA(t,n){return t&131071|n<<17}function Ch(t){return t|2}function ta(t){return(t&131068)>>2}function jp(t,n){return t&-131069|n<<2}function iA(t){return(t&1)===1}function wh(t){return t|1}function oA(t,n,e,r,i,o){let a=o?n.classBindings:n.styleBindings,s=Qi(a),l=ta(a);t[r]=e;let c=!1,d;if(Array.isArray(e)){let u=e;d=u[1],(d===null||Vo(u,d)>0)&&(c=!0)}else d=e;if(i)if(l!==0){let p=Qi(t[s+1]);t[r+1]=wd(p,s),p!==0&&(t[p+1]=jp(t[p+1],r)),t[s+1]=rA(t[s+1],r)}else t[r+1]=wd(s,0),s!==0&&(t[s+1]=jp(t[s+1],r)),s=r;else t[r+1]=wd(l,0),s===0?s=r:t[l+1]=jp(t[l+1],r),l=r;c&&(t[r+1]=Ch(t[r+1])),Q_(t,d,r,!0),Q_(t,d,r,!1),aA(n,d,t,r,o),a=wd(s,l),o?n.classBindings=a:n.styleBindings=a}function aA(t,n,e,r,i){let o=i?t.residualClasses:t.residualStyles;o!=null&&typeof n=="string"&&Vo(o,n)>=0&&(e[r+1]=wh(e[r+1]))}function Q_(t,n,e,r){let i=t[e+1],o=n===null,a=r?Qi(i):ta(i),s=!1;for(;a!==0&&(s===!1||o);){let l=t[a],c=t[a+1];sA(l,n)&&(s=!0,t[a+1]=r?wh(c):Ch(c)),a=r?Qi(c):ta(c)}s&&(t[e+1]=r?Ch(i):wh(i))}function sA(t,n){return t===null||n==null||(Array.isArray(t)?t[1]:t)===n?!0:Array.isArray(t)&&typeof n=="string"?Vo(t,n)>=0:!1}var Fn={textEnd:0,key:0,keyEnd:0,value:0,valueEnd:0};function lA(t){return t.substring(Fn.key,Fn.keyEnd)}function cA(t){return dA(t),K0(t,Z0(t,0,Fn.textEnd))}function K0(t,n){let e=Fn.textEnd;return e===n?-1:(n=Fn.keyEnd=uA(t,Fn.key=n,e),Z0(t,n,e))}function dA(t){Fn.key=0,Fn.keyEnd=0,Fn.value=0,Fn.valueEnd=0,Fn.textEnd=t.length}function Z0(t,n,e){for(;n<e&&t.charCodeAt(n)<=32;)n++;return n}function uA(t,n,e){for(;n<e&&t.charCodeAt(n)>32;)n++;return n}function eo(t,n,e){return X0(t,n,e,!1),eo}function ie(t,n){return X0(t,n,null,!0),ie}function Yt(t){mA(yA,fA,t,!0)}function fA(t,n){for(let e=cA(n);e>=0;e=K0(n,e))ed(t,lA(n),!0)}function X0(t,n,e,r){let i=$(),o=je(),a=bs(2);if(o.firstUpdatePass&&J0(o,t,a,r),n!==Rt&&ln(i,a,n)){let s=o.data[Cn()];eC(o,s,i,i[Pe],t,i[a+1]=xA(n,e),r,a)}}function mA(t,n,e,r){let i=je(),o=bs(2);i.firstUpdatePass&&J0(i,null,o,r);let a=$();if(e!==Rt&&ln(a,o,e)){let s=i.data[Cn()];if(tC(s,r)&&!Q0(i,o)){let l=r?s.classesWithoutHost:s.stylesWithoutHost;l!==null&&(e=Yc(l,e||"")),xh(i,s,a,e,r)}else _A(i,s,a,a[Pe],a[o+1],a[o+1]=vA(t,n,e),r,o)}}function Q0(t,n){return n>=t.expandoStartIndex}function J0(t,n,e,r){let i=t.data;if(i[e+1]===null){let o=i[Cn()],a=Q0(t,e);tC(o,r)&&n===null&&!a&&(n=!1),n=pA(i,o,n,r),oA(i,o,n,e,a,r)}}function pA(t,n,e,r){let i=n_(t),o=r?n.residualClasses:n.residualStyles;if(i===null)(r?n.classBindings:n.styleBindings)===0&&(e=Bp(null,t,n,e,r),e=Rs(e,n.attrs,r),o=null);else{let a=n.directiveStylingLast;if(a===-1||t[a]!==i)if(e=Bp(i,t,n,e,r),o===null){let l=hA(t,n,r);l!==void 0&&Array.isArray(l)&&(l=Bp(null,t,n,l[1],r),l=Rs(l,n.attrs,r),gA(t,n,r,l))}else o=bA(t,n,r)}return o!==void 0&&(r?n.residualClasses=o:n.residualStyles=o),e}function hA(t,n,e){let r=e?n.classBindings:n.styleBindings;if(ta(r)!==0)return t[Qi(r)]}function gA(t,n,e,r){let i=e?n.classBindings:n.styleBindings;t[Qi(i)]=r}function bA(t,n,e){let r,i=n.directiveEnd;for(let o=1+n.directiveStylingLast;o<i;o++){let a=t[o].hostAttrs;r=Rs(r,a,e)}return Rs(r,n.attrs,e)}function Bp(t,n,e,r,i){let o=null,a=e.directiveEnd,s=e.directiveStylingLast;for(s===-1?s=e.directiveStart:s++;s<a&&(o=n[s],r=Rs(r,o.hostAttrs,i),o!==t);)s++;return t!==null&&(e.directiveStylingLast=s),r}function Rs(t,n,e){let r=e?1:2,i=-1;if(n!==null)for(let o=0;o<n.length;o++){let a=n[o];typeof a=="number"?i=a:i===r&&(Array.isArray(t)||(t=t===void 0?[]:["",t]),ed(t,a,e?!0:n[++o]))}return t===void 0?null:t}function vA(t,n,e){if(e==null||e==="")return Nt;let r=[],i=an(e);if(Array.isArray(i))for(let o=0;o<i.length;o++)t(r,i[o],!0);else if(i instanceof Set)for(let o of i)t(r,o,!0);else if(typeof i=="object")for(let o in i)Object.hasOwn(i,o)&&t(r,o,i[o]);else typeof i=="string"&&n(r,i);return r}function yA(t,n,e){let r=String(n);r!==""&&!r.includes(" ")&&ed(t,r,e)}function _A(t,n,e,r,i,o,a,s){i===Rt&&(i=Nt);let l=0,c=0,d=0<i.length?i[0]:null,u=0<o.length?o[0]:null;for(;d!==null||u!==null;){let p=l<i.length?i[l+1]:void 0,m=c<o.length?o[c+1]:void 0,g=null,C;d===u?(l+=2,c+=2,p!==m&&(g=u,C=m)):u===null||d!==null&&d<u?(l+=2,g=d):(c+=2,g=u,C=m),g!==null&&eC(t,n,e,r,g,C,a,s),d=l<i.length?i[l]:null,u=c<o.length?o[c]:null}}function eC(t,n,e,r,i,o,a,s){if(!(n.type&3))return;let l=t.data,c=l[s+1],d=iA(c)?J_(l,n,e,i,ta(c),a):void 0;if(!$d(d)){$d(o)||nA(c)&&(o=J_(l,null,e,i,s,a));let u=lp(Cn(),e);Kk(r,a,u,i,o)}}function J_(t,n,e,r,i,o){let a=n===null,s;for(;i>0;){let l=t[i],c=Array.isArray(l),d=c?l[1]:l,u=d===null,p=e[i+1];p===Rt&&(p=u?Nt:void 0);let m=u?td(p,r):d===r?p:void 0;if(c&&!$d(m)&&(m=td(l,r)),$d(m)&&(s=m,a))return s;let g=t[i+1];i=a?Qi(g):ta(g)}if(n!==null){let l=o?n.residualClasses:n.residualStyles;l!=null&&(s=td(l,r))}return s}function $d(t){return t!==void 0}function xA(t,n){return t==null||t===""||(typeof n=="string"?t=an(t)+n:typeof t=="object"&&(t=ls(an(t)))),t}function tC(t,n){return(t.flags&(n?8:16))!==0}function x(t,n=""){let e=$(),r=je(),i=t+ze,o=r.firstCreatePass?ra(r,i,1,n,null):r.data[i],a=CA(r,e,o,n);e[i]=a,hd()&&Hh(r,e,a,o),Go(o,!1)}var CA=(t,n,e,r)=>(ys(!0),ck(n[Pe],r));function wA(t,n,e,r=""){return ln(t,ei(),e)?n+vr(e)+r:Rt}function SA(t,n,e,r,i,o=""){let a=wp(),s=Jh(t,a,e,i);return bs(2),s?n+vr(e)+r+vr(i)+o:Rt}function EA(t,n,e,r,i,o,a,s=""){let l=wp(),c=LN(t,l,e,i,a);return bs(3),c?n+vr(e)+r+vr(i)+o+vr(a)+s:Rt}function Bt(t){return Kt("",t),Bt}function Kt(t,n,e){let r=$(),i=wA(r,t,n,e);return i!==Rt&&dg(r,Cn(),i),Kt}function cu(t,n,e,r,i){let o=$(),a=SA(o,t,n,e,r,i);return a!==Rt&&dg(o,Cn(),a),cu}function oa(t,n,e,r,i,o,a){let s=$(),l=EA(s,t,n,e,r,i,o,a);return l!==Rt&&dg(s,Cn(),l),oa}function dg(t,n,e){let r=lp(n,t);dk(t[Pe],r,e)}function Zt(t,n,e){yd(n)&&(n=n());let r=$(),i=ei();if(ln(r,i,n)){let o=je(),a=Gi();o0(a,r,t,n,r[Pe],e)}return Zt}function fn(t,n){let e=yd(t);return e&&t.set(n),e}function Xt(t,n){let e=$(),r=je(),i=ft();return Y0(r,e,e[Pe],i,t,n),Xt}function ex(t,n,e){let r=je();r.firstCreatePass&&nC(n,r.data,r.blueprint,Kn(t),e)}function nC(t,n,e,r,i){if(t=Ct(t),Array.isArray(t))for(let o=0;o<t.length;o++)nC(t[o],n,e,r,i);else{let o=je(),a=$(),s=ft(),l=Fi(t)?t:Ct(t.provide),c=rp(t),d=s.providerIndexes&1048575,u=s.directiveStart,p=s.providerIndexes>>20;if(Fi(t)||!t.multi){let m=new Zi(c,i,R,null),g=Hp(l,n,i?d:d+p,u);g===-1?(Wp(Ad(s,a),o,l),Up(o,t,n.length),n.push(l),s.directiveStart++,s.directiveEnd++,i&&(s.providerIndexes+=1048576),e.push(m),a.push(m)):(e[g]=m,a[g]=m)}else{let m=Hp(l,n,d+p,u),g=Hp(l,n,d,d+p),C=m>=0&&e[m],E=g>=0&&e[g];if(i&&!E||!i&&!C){Wp(Ad(s,a),o,l);let Y=MA(i?IA:DA,e.length,i,r,c,t);!i&&E&&(e[g].providerFactory=Y),Up(o,t,n.length,0),n.push(l),s.directiveStart++,s.directiveEnd++,i&&(s.providerIndexes+=1048576),e.push(Y),a.push(Y)}else{let Y=rC(e[i?g:m],c,!i&&r);Up(o,t,m>-1?m:g,Y)}!i&&r&&E&&e[g].componentProviders++}}}function Up(t,n,e,r){let i=Fi(n),o=Vy(n);if(i||o){let l=(o?Ct(n.useClass):n).prototype.ngOnDestroy;if(l){let c=t.destroyHooks||(t.destroyHooks=[]);if(!i&&n.multi){let d=c.indexOf(e);d===-1?c.push(e,[r,l]):c[d+1].push(r,l)}else c.push(e,l)}}}function rC(t,n,e){return e&&t.componentProviders++,t.multi.push(n)-1}function Hp(t,n,e,r){for(let i=e;i<r;i++)if(n[i]===t)return i;return-1}function DA(t,n,e,r,i){return Sh(this.multi,[])}function IA(t,n,e,r,i){let o=this.multi,a;if(this.providerFactory){let s=this.providerFactory.componentProviders,l=Is(r,r[H],this.providerFactory.index,i);a=l.slice(0,s),Sh(o,a);for(let c=s;c<l.length;c++)a.push(l[c])}else a=[],Sh(o,a);return a}function Sh(t,n){for(let e=0;e<t.length;e++){let r=t[e];n.push(r())}return n}function MA(t,n,e,r,i,o){let a=new Zi(t,e,R,null);return a.multi=[],a.index=n,a.componentProviders=0,rC(a,i,r&&!e),a}function _e(t,n){return e=>{e.providersResolver=(r,i)=>ex(r,i?i(t):t,!1),n&&(e.viewProvidersResolver=(r,i)=>ex(r,i?i(n):n,!0))}}function iC(t,n){let e=t[n];return e===Rt?void 0:e}function kA(t,n,e,r,i,o){let a=n+e;return ln(t,a,i)?D0(t,a+1,o?r.call(o,i):r(i)):iC(t,a+1)}function NA(t,n,e,r,i,o,a){let s=n+e;return Jh(t,s,i,o)?D0(t,s+2,a?r.call(a,i,o):r(i,o)):iC(t,s+2)}function to(t,n){let e=je(),r,i=t+ze;e.firstCreatePass?(r=TA(n,e.pipeRegistry),e.data[i]=r,r.onDestroy&&(e.destroyHooks??=[]).push(i,r.onDestroy)):r=e.data[i];let o=r.factory||(r.factory=Kr(r.type,!0)),a,s=Vt(R);try{let l=Td(!1),c=o();return Td(l),cp(e,$(),i,c),c}finally{Vt(s)}}function TA(t,n){if(n)for(let e=n.length-1;e>=0;e--){let r=n[e];if(t===r.name)return r}}function ug(t,n,e){let r=t+ze,i=$(),o=od(i,r);return oC(i,r)?kA(i,Cp(),n,o.transform,e,o):o.transform(e)}function Gs(t,n,e,r){let i=t+ze,o=$(),a=od(o,i);return oC(o,i)?NA(o,Cp(),n,a.transform,e,r,a):a.transform(e,r)}function oC(t,n){return t[H].data[n].pure}function qs(t,n){return Jd(t,n)}var aC=(()=>{class t{applicationErrorHandler=f(rn);appRef=f(dn);taskService=f(wr);ngZone=f(A);zonelessEnabled=f(xs);tracing=f(Ln,{optional:!0});zoneIsDefined=typeof Zone<"u"&&!!Zone.root.run;schedulerTickApplyArgs=[{data:{__scheduler_tick__:!0}}];subscriptions=new be;angularZoneId=this.zoneIsDefined?this.ngZone._inner?.get(as):null;scheduleInRootZone=!this.zonelessEnabled&&this.zoneIsDefined&&(f(Tp,{optional:!0})??!1);cancelScheduledCallback=null;useMicrotaskScheduler=!1;runningTick=!1;pendingRenderTaskId=null;constructor(){this.subscriptions.add(this.appRef.afterTick.subscribe(()=>{let e=this.taskService.add();if(!this.runningTick&&(this.cleanup(),!this.zonelessEnabled||this.appRef.includeAllTestViews)){this.taskService.remove(e);return}this.switchToMicrotaskScheduler(),this.taskService.remove(e)})),this.subscriptions.add(this.ngZone.onUnstable.subscribe(()=>{this.runningTick||this.cleanup()}))}switchToMicrotaskScheduler(){this.ngZone.runOutsideAngular(()=>{let e=this.taskService.add();this.useMicrotaskScheduler=!0,queueMicrotask(()=>{this.useMicrotaskScheduler=!1,this.taskService.remove(e)})})}notify(e){if(!this.zonelessEnabled&&e===5)return;switch(e){case 0:case 2:{this.appRef.dirtyFlags|=2;break}case 3:case 4:case 5:case 1:{this.appRef.dirtyFlags|=4;break}case 6:{this.appRef.dirtyFlags|=2;break}case 12:{this.appRef.dirtyFlags|=16;break}case 13:{this.appRef.dirtyFlags|=2;break}case 11:break;default:this.appRef.dirtyFlags|=8}if(this.appRef.tracingSnapshot=this.tracing?.snapshot(this.appRef.tracingSnapshot)??null,!this.shouldScheduleTick())return;let r=this.useMicrotaskScheduler?d_:Mp;this.pendingRenderTaskId=this.taskService.add(),this.scheduleInRootZone?this.cancelScheduledCallback=Zone.root.run(()=>r(()=>this.tick())):this.cancelScheduledCallback=this.ngZone.runOutsideAngular(()=>r(()=>this.tick()))}shouldScheduleTick(){return!(this.appRef.destroyed||this.pendingRenderTaskId!==null||this.runningTick||this.appRef._runningTick||!this.zonelessEnabled&&this.zoneIsDefined&&Zone.current.get(as+this.angularZoneId))}tick(){if(this.runningTick||this.appRef.destroyed)return;if(this.appRef.dirtyFlags===0){this.cleanup();return}!this.zonelessEnabled&&this.appRef.dirtyFlags&7&&(this.appRef.dirtyFlags|=1);let e=this.taskService.add();try{this.ngZone.run(()=>{this.runningTick=!0,this.appRef._tick()},void 0,this.schedulerTickApplyArgs)}catch(r){this.applicationErrorHandler(r)}finally{this.taskService.remove(e),this.cleanup()}}ngOnDestroy(){this.subscriptions.unsubscribe(),this.cleanup()}cleanup(){if(this.runningTick=!1,this.cancelScheduledCallback?.(),this.cancelScheduledCallback=null,this.pendingRenderTaskId!==null){let e=this.pendingRenderTaskId;this.pendingRenderTaskId=null,this.taskService.remove(e)}}static \u0275fac=function(r){return new(r||t)};static \u0275prov=M({token:t,factory:t.\u0275fac})}return t})();function sC(){return[{provide:Gn,useExisting:aC},{provide:A,useClass:ss},{provide:xs,useValue:!0}]}var fg=(()=>{class t{compileModuleSync(e){return new Ud(e)}compileModuleAsync(e){return Promise.resolve(this.compileModuleSync(e))}clearCache(){}clearCacheFor(e){}getModuleId(e){}static \u0275fac=function(r){return new(r||t)};static \u0275prov=M({token:t,factory:t.\u0275fac})}return t})();function AA(){return typeof $localize<"u"&&$localize.locale||Ws}var Ys=new v("",{factory:()=>f(Ys,{optional:!0,skipSelf:!0})||AA()});function gt(t,n){return qa(t,n?.equal)}function te(t){return Wv(t)}var lC=class t extends Error{_brand;constructor(n){super(n)}static IDLE=new t("IDLE");static LOADING=new t("LOADING")},RA=t=>t;function du(t,n){if(typeof t=="function"){let e=pm(t,RA,n?.equal);return cC(e,void 0,n?.set)}else{let e=pm(t.source,t.computation,t.equal);return cC(e,void 0,t.set)}}function cC(t,n,e){let r=t[Ze],i=t;if(e!==void 0){let o=a=>hm(r,a);i.set=a=>e(a,o),i.update=a=>e(a(te(t)),o)}else i.set=o=>hm(r,o),i.update=o=>$v(r,o);return i.asReadonly=gd.bind(t),i}function gC(t,n){let e=Object.create(ix);e.value=t,e.transformFn=n?.transform;function r(){if(cr(e),e.value===Wd){let i=null;throw new S(-950,i)}return e.value}return r[Ze]=e,r}var Sn=class{attributeName;constructor(n){this.attributeName=n}__NG_ELEMENT_ID__=()=>Fs(this.attributeName);toString(){return`HostAttributeToken ${this.attributeName}`}};function bg(t){return qA(t)?t.default:t}function qA(t){return t&&typeof t=="object"&&"default"in t}function dC(t,n){return gC(t,n)}function YA(t){return gC(Wd,t)}var no=(dC.required=YA,dC);function uC(t,n){return ig(n)}function KA(t,n){return og(n)}var Zs=(uC.required=KA,uC);function fC(t,n){return ig(n)}function ZA(t,n){return og(n)}var bC=(fC.required=ZA,fC);var XA=1e4;var F5=XA-1e3;var Ve=(()=>{class t{static __NG_ELEMENT_ID__=QA}return t})();function QA(t){return JA(ft(),$(),(t&16)===16)}function JA(t,n,e){if(Cr(t)&&!e){let r=_n(t.index,n);return new ii(r,r)}else if(t.type&175){let r=n[Tt];return new ii(r,n)}return null}var pg=new v(""),eR=new v("");function Ks(t){return!t.moduleRef}function tR(t){let n=Ks(t)?t.r3Injector:t.moduleRef.injector,e=n.get(A);return e.run(()=>{Ks(t)?t.r3Injector.resolveInjectorInitializers():t.moduleRef.resolveInjectorInitializers();let r=n.get(rn),i;if(e.runOutsideAngular(()=>{i=e.onError.subscribe({next:r})}),Ks(t)){let o=()=>n.destroy(),a=t.platformInjector.get(pg);a.add(o),n.onDestroy(()=>{i.unsubscribe(),a.delete(o)})}else{let o=()=>t.moduleRef.destroy(),a=t.platformInjector.get(pg);a.add(o),t.moduleRef.onDestroy(()=>{Ds(t.allPlatformModules,t.moduleRef),i.unsubscribe(),a.delete(o)})}return rR(r,e,()=>{let o=n.get(wr),a=o.add(),s=n.get(ag);return s.runInitializers(),s.donePromise.then(()=>{let l=n.get(Ys,Ws);if(q0(l||Ws),!n.get(eR,!0))return Ks(t)?n.get(dn):(t.allPlatformModules.push(t.moduleRef),t.moduleRef);if(Ks(t)){let d=n.get(dn);return t.rootComponent!==void 0&&d.bootstrap(t.rootComponent),d}else return nR?.(t.moduleRef,t.allPlatformModules),t.moduleRef}).finally(()=>{o.remove(a)})})})}var nR;function rR(t,n,e){try{let r=e();return Jn(r)?r.catch(i=>{throw n.runOutsideAngular(()=>t(i)),i}):r}catch(r){throw n.runOutsideAngular(()=>t(r)),r}}var uu=null;function iR(t=[],n){return pe.create({name:n,providers:[{provide:ms,useValue:"platform"},{provide:pg,useValue:new Set([()=>uu=null])},...t]})}function oR(t=[]){if(uu)return uu;let n=iR(t);return uu=n,W0(),aR(n),n}function aR(t){let n=t.get(bd,null);ut(t,()=>{n?.forEach(e=>e())})}function vC(t){let{rootComponent:n,appProviders:e,platformProviders:r,platformRef:i}=t;Ne(Ce.BootstrapApplicationStart);try{let o=i?.injector??oR(r),a=[sC(),p_,...e||[]],s=new Ts({providers:a,parent:o,debugName:"",runEnvironmentInitializers:!1});return tR({r3Injector:s.injector,platformInjector:o,rootComponent:n})}catch(o){return Promise.reject(o)}finally{Ne(Ce.BootstrapApplicationEnd)}}function T(t){return typeof t=="boolean"?t:t!=null&&t!=="false"}function bt(t,n=NaN){return!isNaN(parseFloat(t))&&!isNaN(Number(t))?Number(t):n}var mg=Symbol("NOT_SET"),yC=new Set,sR=X(y({},Mo),{kind:"afterRenderEffectPhase",consumerIsAlwaysLive:!0,consumerAllowSignalWrites:!0,value:mg,cleanup:null,consumerMarkedDirty(){if(this.sequence.impl.executing){if(this.sequence.lastPhase===null||this.sequence.lastPhase<this.phase)return;this.sequence.erroredOrDestroyed=!0}this.sequence.scheduler.notify(7)},phaseFn(t){if(this.sequence.lastPhase=this.phase,!this.dirty)return this.signal;if(this.dirty=!1,this.value!==mg&&!Do(this))return this.signal;try{for(let i of this.cleanup??yC)i()}finally{this.cleanup?.clear()}let n=[];t!==void 0&&n.push(t),n.push(this.registerCleanupFn);let e=dr(this),r;try{r=this.userFn.apply(null,n)}finally{$r(this,e)}return(this.value===mg||!this.equal(this.value,r))&&(this.value=r,this.version++),this.signal}}),hg=class extends Ms{scheduler;lastPhase=null;nodes=[void 0,void 0,void 0,void 0];onDestroyFns=null;constructor(n,e,r,i,o,a=null,s){super(n,[void 0,void 0,void 0,void 0],r,!1,o.get(dt),a),this.scheduler=i;for(let l of jh){let c=e[l];if(c===void 0)continue;let d=Object.create(sR);d.sequence=this,d.phase=l,d.userFn=c,d.dirty=!0,d.signal=()=>(cr(d),d.value),d.signal[Ze]=d,d.registerCleanupFn=u=>(d.cleanup??=new Set).add(u),this.nodes[l]=d,this.hooks[l]=u=>d.phaseFn(u)}}afterRun(){super.afterRun(),this.lastPhase=null}destroy(){if(this.onDestroyFns!==null)for(let n of this.onDestroyFns)n();super.destroy();for(let n of this.nodes)if(n)try{for(let e of n.cleanup??yC)e()}finally{Wr(n)}}};function Xs(t,n){let e=n?.injector??f(pe),r=e.get(Gn),i=e.get(Kd),o=e.get(Ln,null,{optional:!0});i.impl??=e.get(Bh);let a=t;typeof a=="function"&&(a={mixedReadWrite:t});let s=e.get(qo,null,{optional:!0}),l=new hg(i.impl,[a.earlyRead,a.write,a.mixedReadWrite,a.read],s?.view,r,e,o?.snapshot(null),void 0);return i.impl.register(l),l}function fu(t,n){let e=Zr(t),r=n.elementInjector||Bo(),o=new ea(e).create(r,n.projectableNodes,n.hostElement,n.environmentInjector,n.directives,n.bindings);return n.onError&&(o.hostView._lView[zo]=n.onError),o}var _C=null;function En(){return _C}function vg(t){_C??=t}var Qs=class{},aa=(()=>{class t{historyGo(e){throw new Error("")}static \u0275fac=function(r){return new(r||t)};static \u0275prov=re({token:t,factory:()=>f(xC),providedIn:"platform"})}return t})();var xC=(()=>{class t extends aa{_location;_history;_doc=f(K);constructor(){super(),this._location=window.location,this._history=window.history}getBaseHrefFromDOM(){return En().getBaseHref(this._doc)}onPopState(e){let r=En().getGlobalEventTarget(this._doc,"window");return r.addEventListener("popstate",e,!1),()=>r.removeEventListener("popstate",e)}onHashChange(e){let r=En().getGlobalEventTarget(this._doc,"window");return r.addEventListener("hashchange",e,!1),()=>r.removeEventListener("hashchange",e)}get href(){return this._location.href}get protocol(){return this._location.protocol}get hostname(){return this._location.hostname}get port(){return this._location.port}get pathname(){return this._location.pathname}get search(){return this._location.search}get hash(){return this._location.hash}set pathname(e){this._location.pathname=e}pushState(e,r,i){this._history.pushState(e,r,i)}replaceState(e,r,i){this._history.replaceState(e,r,i)}forward(){this._history.forward()}back(){this._history.back()}historyGo(e=0){this._history.go(e)}getState(){return this._history.state}static \u0275fac=function(r){return new(r||t)};static \u0275prov=re({token:t,factory:()=>new t,providedIn:"platform"})}return t})();function SC(t,n){return t?n?t.endsWith("/")?n.startsWith("/")?t+n.slice(1):t+n:n.startsWith("/")?t+n:`${t}/${n}`:t:n}function CC(t){let n=t.search(/#|\?|$/);return t[n-1]==="/"?t.slice(0,n-1)+t.slice(n):t}function oi(t){return t&&t[0]!=="?"?`?${t}`:t}var sa=(()=>{class t{historyGo(e){throw new Error("")}static \u0275fac=function(r){return new(r||t)};static \u0275prov=re({token:t,factory:()=>f(cR),providedIn:"root"})}return t})(),lR=new v(""),cR=(()=>{class t extends sa{_platformLocation;_baseHref;_removeListenerFns=[];constructor(e,r){super(),this._platformLocation=e,this._baseHref=r??this._platformLocation.getBaseHrefFromDOM()??f(K).location?.origin??""}ngOnDestroy(){for(;this._removeListenerFns.length;)this._removeListenerFns.pop()()}onPopState(e){this._removeListenerFns.push(this._platformLocation.onPopState(e),this._platformLocation.onHashChange(e))}getBaseHref(){return this._baseHref}prepareExternalUrl(e){return SC(this._baseHref,e)}path(e=!1){let r=this._platformLocation.pathname+oi(this._platformLocation.search),i=this._platformLocation.hash;return i&&e?`${r}${i}`:r}pushState(e,r,i,o){let a=this.prepareExternalUrl(i+oi(o));this._platformLocation.pushState(e,r,a)}replaceState(e,r,i,o){let a=this.prepareExternalUrl(i+oi(o));this._platformLocation.replaceState(e,r,a)}forward(){this._platformLocation.forward()}back(){this._platformLocation.back()}getState(){return this._platformLocation.getState()}historyGo(e=0){this._platformLocation.historyGo?.(e)}static \u0275fac=function(r){return new(r||t)(P(aa),P(lR,8))};static \u0275prov=re({token:t,factory:t.\u0275fac,providedIn:"root"})}return t})();var ai=(()=>{class t{_subject=new D;_basePath;_locationStrategy;_urlChangeListeners=[];_urlChangeSubscription=null;constructor(e){this._locationStrategy=e;let r=this._locationStrategy.getBaseHref();this._basePath=fR(CC(wC(r))),this._locationStrategy.onPopState(i=>{let o={url:this.path(!0),pop:!0,state:i.state,type:i.type};i.hasUAVisualTransition&&(o.hasUAVisualTransition=!0),this._subject.next(o)})}ngOnDestroy(){this._urlChangeSubscription?.unsubscribe(),this._urlChangeListeners=[]}path(e=!1){return this.normalize(this._locationStrategy.path(e))}getState(){return this._locationStrategy.getState()}isCurrentPathEqualTo(e,r=""){return this.path()==this.normalize(e+oi(r))}normalize(e){return t.stripTrailingSlash(uR(this._basePath,wC(e)))}prepareExternalUrl(e){return e&&e[0]!=="/"&&(e="/"+e),this._locationStrategy.prepareExternalUrl(e)}go(e,r="",i=null){this._locationStrategy.pushState(i,"",e,r),this._notifyUrlChangeListeners(this.prepareExternalUrl(e+oi(r)),i)}replaceState(e,r="",i=null){this._locationStrategy.replaceState(i,"",e,r),this._notifyUrlChangeListeners(this.prepareExternalUrl(e+oi(r)),i)}forward(){this._locationStrategy.forward()}back(){this._locationStrategy.back()}historyGo(e=0){this._locationStrategy.historyGo?.(e)}onUrlChange(e){return this._urlChangeListeners.push(e),this._urlChangeSubscription??=this.subscribe(r=>{this._notifyUrlChangeListeners(r.url,r.state)}),()=>{let r=this._urlChangeListeners.indexOf(e);this._urlChangeListeners.splice(r,1),this._urlChangeListeners.length===0&&(this._urlChangeSubscription?.unsubscribe(),this._urlChangeSubscription=null)}}_notifyUrlChangeListeners(e="",r){this._urlChangeListeners.forEach(i=>i(e,r))}subscribe(e,r,i){return this._subject.subscribe({next:e,error:r??void 0,complete:i??void 0})}static normalizeQueryParams=oi;static joinWithSlash=SC;static stripTrailingSlash=CC;static \u0275fac=function(r){return new(r||t)(P(sa))};static \u0275prov=re({token:t,factory:()=>dR(),providedIn:"root"})}return t})();function dR(){return new ai(P(sa))}function uR(t,n){if(!t||!n.startsWith(t))return n;let e=n.substring(t.length);return e===""||["/",";","?","#"].includes(e[0])?e:n}function wC(t){return t.replace(/\/index\.html$/,"")}function fR(t){if(new RegExp("^(https?:)?//").test(t)){let[,e]=t.split(/\/\/[^\/]+/);return e}return t}var Ft=(function(t){return t[t.Format=0]="Format",t[t.Standalone=1]="Standalone",t})(Ft||{}),Oe=(function(t){return t[t.Narrow=0]="Narrow",t[t.Abbreviated=1]="Abbreviated",t[t.Wide=2]="Wide",t[t.Short=3]="Short",t})(Oe||{}),Qt=(function(t){return t[t.Short=0]="Short",t[t.Medium=1]="Medium",t[t.Long=2]="Long",t[t.Full=3]="Full",t})(Qt||{}),Rr={Decimal:0,Group:1,List:2,PercentSign:3,PlusSign:4,MinusSign:5,Exponential:6,SuperscriptingExponent:7,PerMille:8,Infinity:9,NaN:10,TimeSeparator:11,CurrencyDecimal:12,CurrencyGroup:13};function IC(t){return un(t)[lt.LocaleId]}function MC(t,n,e){let r=un(t),i=[r[lt.DayPeriodsFormat],r[lt.DayPeriodsStandalone]],o=Dn(i,n);return Dn(o,e)}function kC(t,n,e){let r=un(t),i=[r[lt.DaysFormat],r[lt.DaysStandalone]],o=Dn(i,n);return Dn(o,e)}function NC(t,n,e){let r=un(t),i=[r[lt.MonthsFormat],r[lt.MonthsStandalone]],o=Dn(i,n);return Dn(o,e)}function TC(t,n){let r=un(t)[lt.Eras];return Dn(r,n)}function Js(t,n){let e=un(t);return Dn(e[lt.DateFormat],n)}function el(t,n){let e=un(t);return Dn(e[lt.TimeFormat],n)}function tl(t,n){let r=un(t)[lt.DateTimeFormat];return Dn(r,n)}function nl(t,n){let e=un(t),r=e[lt.NumberSymbols][n];if(typeof r>"u"){if(n===Rr.CurrencyDecimal)return e[lt.NumberSymbols][Rr.Decimal];if(n===Rr.CurrencyGroup)return e[lt.NumberSymbols][Rr.Group]}return r}function AC(t){if(!t[lt.ExtraData])throw new S(2303,!1)}function RC(t){let n=un(t);return AC(n),(n[lt.ExtraData][2]||[]).map(r=>typeof r=="string"?yg(r):[yg(r[0]),yg(r[1])])}function OC(t,n,e){let r=un(t);AC(r);let i=[r[lt.ExtraData][0],r[lt.ExtraData][1]],o=Dn(i,n)||[];return Dn(o,e)||[]}function Dn(t,n){for(let e=n;e>-1;e--)if(typeof t[e]<"u")return t[e];throw new S(2304,!1)}function yg(t){let[n,e]=t.split(":");return{hours:+n,minutes:+e}}var pR=/^(\d{4,})-?(\d\d)-?(\d\d)(?:T(\d\d)(?::?(\d\d)(?::?(\d\d)(?:\.(\d+))?)?)?(Z|([+-])(\d\d):?(\d\d))?)?$/,mu=Object.create(null),hR=/((?:[^BEGHLMOSWYZabcdhmswyz']+)|(?:'(?:[^']|'')*')|(?:G{1,5}|y{1,4}|Y{1,4}|M{1,5}|L{1,5}|w{1,2}|W{1}|d{1,2}|E{1,6}|c{1,6}|a{1,5}|b{1,5}|B{1,5}|h{1,2}|H{1,2}|m{1,2}|s{1,2}|S{1,3}|z{1,4}|Z{1,5}|O{1,4}))([\s\S]*)/,gR=256;function FC(t,n,e,r){let i=DR(t);bR(n),n=Ar(e,n)||n;let a=[],s;for(;n;)if(s=hR.exec(n),s){a=a.concat(s.slice(1));let d=a.pop();if(!d)break;n=d}else{a.push(n);break}let l=i.getTimezoneOffset();r&&(l=LC(r,l),i=ER(i,r));let c="";return a.forEach(d=>{let u=wR(d);c+=u?u(i,e,l):d==="''"?"'":d.replace(/(^'|'$)/g,"").replace(/''/g,"'")}),c}function bR(t){if(t.length>gR)throw new S(2300,!1)}function vu(t,n,e){let r=new Date(0);return r.setFullYear(t,n,e),r.setHours(0,0,0),r}function Ar(t,n){let e=IC(t);if(mu[e]??=Object.create(null),mu[e][n])return mu[e][n];let r="";switch(n){case"shortDate":r=Js(t,Qt.Short);break;case"mediumDate":r=Js(t,Qt.Medium);break;case"longDate":r=Js(t,Qt.Long);break;case"fullDate":r=Js(t,Qt.Full);break;case"shortTime":r=el(t,Qt.Short);break;case"mediumTime":r=el(t,Qt.Medium);break;case"longTime":r=el(t,Qt.Long);break;case"fullTime":r=el(t,Qt.Full);break;case"short":let i=Ar(t,"shortTime"),o=Ar(t,"shortDate");r=pu(tl(t,Qt.Short),[i,o]);break;case"medium":let a=Ar(t,"mediumTime"),s=Ar(t,"mediumDate");r=pu(tl(t,Qt.Medium),[a,s]);break;case"long":let l=Ar(t,"longTime"),c=Ar(t,"longDate");r=pu(tl(t,Qt.Long),[l,c]);break;case"full":let d=Ar(t,"fullTime"),u=Ar(t,"fullDate");r=pu(tl(t,Qt.Full),[d,u]);break}return r&&(mu[e][n]=r),r}function pu(t,n){return n&&(t=t.replace(/\{([^}]+)}/g,function(e,r){return Object.hasOwn(n,r)?n[r]:e})),t}function jn(t,n,e="-",r,i){let o="";(t<0||i&&t<=0)&&(i?t=-t+1:(t=-t,o=e));let a=String(t);for(;a.length<n;)a="0"+a;return r&&(a=a.slice(a.length-n)),o+a}function vR(t,n){return jn(t,3).substring(0,n)}function ct(t,n,e=0,r=!1,i=!1){return function(o,a){let s=yR(t,o);if((e>0||s>-e)&&(s+=e),t===3)s===0&&e===-12&&(s=12);else if(t===6)return vR(s,n);let l=nl(a,Rr.MinusSign);return jn(s,n,l,r,i)}}function yR(t,n){switch(t){case 0:return n.getFullYear();case 1:return n.getMonth();case 2:return n.getDate();case 3:return n.getHours();case 4:return n.getMinutes();case 5:return n.getSeconds();case 6:return n.getMilliseconds();case 7:return n.getDay();default:throw new S(2301,!1)}}function Ue(t,n,e=Ft.Format,r=!1){return function(i,o){return _R(i,o,t,n,e,r)}}function _R(t,n,e,r,i,o){switch(e){case 2:return NC(n,i,r)[t.getMonth()];case 1:return kC(n,i,r)[t.getDay()];case 0:let a=t.getHours(),s=t.getMinutes();if(o){let c=RC(n),d=OC(n,i,r),u=c.findIndex(p=>{if(Array.isArray(p)){let[m,g]=p,C=a>=m.hours&&s>=m.minutes,E=a<g.hours||a===g.hours&&s<g.minutes;if(m.hours<g.hours){if(C&&E)return!0}else if(C||E)return!0}else if(p.hours===a&&p.minutes===s)return!0;return!1});if(u!==-1)return d[u]}return MC(n,i,r)[a<12?0:1];case 3:return TC(n,r)[t.getFullYear()<=0?0:1];default:let l=e;throw new S(2302,!1)}}function hu(t){return function(n,e,r){let i=-1*r,o=nl(e,Rr.MinusSign),a=i>0?Math.floor(i/60):Math.ceil(i/60);switch(t){case 0:return(i>=0?"+":"")+jn(a,2,o)+jn(Math.abs(i%60),2,o);case 1:return"GMT"+(i>=0?"+":"")+jn(a,1,o);case 2:return"GMT"+(i>=0?"+":"")+jn(a,2,o)+":"+jn(Math.abs(i%60),2,o);case 3:return r===0?"Z":(i>=0?"+":"")+jn(a,2,o)+":"+jn(Math.abs(i%60),2,o);default:throw new S(2310,!1)}}}var xR=0,bu=4;function CR(t){let n=vu(t,xR,1).getDay();return vu(t,0,1+(n<=bu?bu:bu+7)-n)}function PC(t){let n=t.getDay(),e=n===0?-3:bu-n;return vu(t.getFullYear(),t.getMonth(),t.getDate()+e)}function _g(t,n=!1){return function(e,r){let i;if(n){let o=new Date(e.getFullYear(),e.getMonth(),1).getDay()-1,a=e.getDate();i=1+Math.floor((a+o)/7)}else{let o=PC(e),a=CR(o.getFullYear()),s=o.getTime()-a.getTime();i=1+Math.round(s/6048e5)}return jn(i,t,nl(r,Rr.MinusSign))}}function gu(t,n=!1){return function(e,r){let o=PC(e).getFullYear();return jn(o,t,nl(r,Rr.MinusSign),n)}}var xg=Object.create(null);function wR(t){if(xg[t])return xg[t];let n;switch(t){case"G":case"GG":case"GGG":n=Ue(3,Oe.Abbreviated);break;case"GGGG":n=Ue(3,Oe.Wide);break;case"GGGGG":n=Ue(3,Oe.Narrow);break;case"y":n=ct(0,1,0,!1,!0);break;case"yy":n=ct(0,2,0,!0,!0);break;case"yyy":n=ct(0,3,0,!1,!0);break;case"yyyy":n=ct(0,4,0,!1,!0);break;case"Y":n=gu(1);break;case"YY":n=gu(2,!0);break;case"YYY":n=gu(3);break;case"YYYY":n=gu(4);break;case"M":case"L":n=ct(1,1,1);break;case"MM":case"LL":n=ct(1,2,1);break;case"MMM":n=Ue(2,Oe.Abbreviated);break;case"MMMM":n=Ue(2,Oe.Wide);break;case"MMMMM":n=Ue(2,Oe.Narrow);break;case"LLL":n=Ue(2,Oe.Abbreviated,Ft.Standalone);break;case"LLLL":n=Ue(2,Oe.Wide,Ft.Standalone);break;case"LLLLL":n=Ue(2,Oe.Narrow,Ft.Standalone);break;case"w":n=_g(1);break;case"ww":n=_g(2);break;case"W":n=_g(1,!0);break;case"d":n=ct(2,1);break;case"dd":n=ct(2,2);break;case"c":case"cc":n=ct(7,1);break;case"ccc":n=Ue(1,Oe.Abbreviated,Ft.Standalone);break;case"cccc":n=Ue(1,Oe.Wide,Ft.Standalone);break;case"ccccc":n=Ue(1,Oe.Narrow,Ft.Standalone);break;case"cccccc":n=Ue(1,Oe.Short,Ft.Standalone);break;case"E":case"EE":case"EEE":n=Ue(1,Oe.Abbreviated);break;case"EEEE":n=Ue(1,Oe.Wide);break;case"EEEEE":n=Ue(1,Oe.Narrow);break;case"EEEEEE":n=Ue(1,Oe.Short);break;case"a":case"aa":case"aaa":n=Ue(0,Oe.Abbreviated);break;case"aaaa":n=Ue(0,Oe.Wide);break;case"aaaaa":n=Ue(0,Oe.Narrow);break;case"b":case"bb":case"bbb":n=Ue(0,Oe.Abbreviated,Ft.Standalone,!0);break;case"bbbb":n=Ue(0,Oe.Wide,Ft.Standalone,!0);break;case"bbbbb":n=Ue(0,Oe.Narrow,Ft.Standalone,!0);break;case"B":case"BB":case"BBB":n=Ue(0,Oe.Abbreviated,Ft.Format,!0);break;case"BBBB":n=Ue(0,Oe.Wide,Ft.Format,!0);break;case"BBBBB":n=Ue(0,Oe.Narrow,Ft.Format,!0);break;case"h":n=ct(3,1,-12);break;case"hh":n=ct(3,2,-12);break;case"H":n=ct(3,1);break;case"HH":n=ct(3,2);break;case"m":n=ct(4,1);break;case"mm":n=ct(4,2);break;case"s":n=ct(5,1);break;case"ss":n=ct(5,2);break;case"S":n=ct(6,1);break;case"SS":n=ct(6,2);break;case"SSS":n=ct(6,3);break;case"Z":case"ZZ":case"ZZZ":n=hu(0);break;case"ZZZZZ":n=hu(3);break;case"O":case"OO":case"OOO":case"z":case"zz":case"zzz":n=hu(1);break;case"OOOO":case"ZZZZ":case"zzzz":n=hu(2);break;default:return null}return xg[t]=n,n}function LC(t,n){t=t.replace(/:/g,"");let e=Date.parse("Jan 01, 1970 00:00:00 "+t)/6e4;return isNaN(e)?n:e}function SR(t,n){return t=new Date(t.getTime()),t.setMinutes(t.getMinutes()+n),t}function ER(t,n,e){let i=t.getTimezoneOffset(),o=LC(n,i);return SR(t,-1*(o-i))}function DR(t){if(EC(t))return t;if(typeof t=="number"&&!isNaN(t))return new Date(t);if(typeof t=="string"){if(t=t.trim(),/^(\d{4}(-\d{1,2}(-\d{1,2})?)?)$/.test(t)){let[i,o=1,a=1]=t.split("-").map(s=>+s);return vu(i,o-1,a)}let e=parseFloat(t);if(!isNaN(t-e))return new Date(e);let r;if(r=t.match(pR))return IR(r)}let n=new Date(t);if(!EC(n))throw new S(2311,!1);return n}function IR(t){let n=new Date(0),e=0,r=0,i=t[8]?n.setUTCFullYear:n.setFullYear,o=t[8]?n.setUTCHours:n.setHours;t[9]&&(e=Number(t[9]+t[10]),r=Number(t[9]+t[11])),i.call(n,Number(t[1]),Number(t[2])-1,Number(t[3]));let a=Number(t[4]||0)-e,s=Number(t[5]||0)-r,l=Number(t[6]||0),c=Math.floor(parseFloat("0."+(t[7]||0))*1e3);return o.call(n,a,s,l,c),n}function EC(t){return t instanceof Date&&!isNaN(t.valueOf())}var Sg=(()=>{class t{_viewContainer;_context=new yu;_thenTemplateRef=null;_elseTemplateRef=null;_thenViewRef=null;_elseViewRef=null;constructor(e,r){this._viewContainer=e,this._thenTemplateRef=r}set ngIf(e){this._context.$implicit=this._context.ngIf=e,this._updateView()}set ngIfThen(e){DC(e,!1),this._thenTemplateRef=e,this._thenViewRef=null,this._updateView()}set ngIfElse(e){DC(e,!1),this._elseTemplateRef=e,this._elseViewRef=null,this._updateView()}_updateView(){this._context.$implicit?this._thenViewRef||(this._viewContainer.clear(),this._elseViewRef=null,this._thenTemplateRef&&(this._thenViewRef=this._viewContainer.createEmbeddedView(this._thenTemplateRef,this._context))):this._elseViewRef||(this._viewContainer.clear(),this._thenViewRef=null,this._elseTemplateRef&&(this._elseViewRef=this._viewContainer.createEmbeddedView(this._elseTemplateRef,this._context)))}static ngIfUseIfTypeGuard;static ngTemplateGuard_ngIf;static ngTemplateContextGuard(e,r){return!0}static \u0275fac=function(r){return new(r||t)(R(Ot),R(sn))};static \u0275dir=I({type:t,selectors:[["","ngIf",""]],inputs:{ngIf:"ngIf",ngIfThen:"ngIfThen",ngIfElse:"ngIfElse"}})}return t})(),yu=class{$implicit=null;ngIf=null};function DC(t,n){if(t&&!t.createEmbeddedView)throw new S(2020,!1)}var Eg=(()=>{class t{_viewContainerRef;_viewRef=null;ngTemplateOutletContext=null;ngTemplateOutlet=null;ngTemplateOutletInjector=null;injector=f(pe);constructor(e){this._viewContainerRef=e}ngOnChanges(e){if(this._shouldRecreateView(e)){let r=this._viewContainerRef;if(this._viewRef&&r.remove(r.indexOf(this._viewRef)),!this.ngTemplateOutlet){this._viewRef=null;return}let i=this._createContextForwardProxy();this._viewRef=r.createEmbeddedView(this.ngTemplateOutlet,i,{injector:this._getInjector()})}}_getInjector(){return this.ngTemplateOutletInjector==="outlet"?this.injector:this.ngTemplateOutletInjector??void 0}_shouldRecreateView(e){return!!e.ngTemplateOutlet||!!e.ngTemplateOutletInjector}_createContextForwardProxy(){return new Proxy({},{set:(e,r,i)=>this.ngTemplateOutletContext?Reflect.set(this.ngTemplateOutletContext,r,i):!1,get:(e,r,i)=>{if(this.ngTemplateOutletContext)return Reflect.get(this.ngTemplateOutletContext,r,i)}})}static \u0275fac=function(r){return new(r||t)(R(Ot))};static \u0275dir=I({type:t,selectors:[["","ngTemplateOutlet",""]],inputs:{ngTemplateOutletContext:"ngTemplateOutletContext",ngTemplateOutlet:"ngTemplateOutlet",ngTemplateOutletInjector:"ngTemplateOutletInjector"},features:[Le]})}return t})();function VC(t,n){return new S(2100,!1)}var Cg=class{createSubscription(n,e,r){return te(()=>n.subscribe({next:e,error:r}))}dispose(n){te(()=>n.unsubscribe())}},wg=class{createSubscription(n,e,r){return n.then(i=>e?.(i),i=>r?.(i)),{unsubscribe:()=>{e=null,r=null}}}dispose(n){n.unsubscribe()}},MR=new wg,kR=new Cg,Dg=(()=>{class t{_ref;_latestValue=null;markForCheckOnValueUpdate=!0;_subscription=null;_obj=null;_strategy=null;applicationErrorHandler=f(rn);constructor(e){this._ref=e}ngOnDestroy(){this._subscription&&this._dispose(),this._ref=null}transform(e){if(!this._obj){if(e)try{this.markForCheckOnValueUpdate=!1,this._subscribe(e)}finally{this.markForCheckOnValueUpdate=!0}return this._latestValue}return e!==this._obj?(this._dispose(),this.transform(e)):this._latestValue}_subscribe(e){this._obj=e,this._strategy=this._selectStrategy(e),this._subscription=this._strategy.createSubscription(e,r=>this._updateLatestValue(e,r),r=>this.applicationErrorHandler(r))}_selectStrategy(e){if(Jn(e))return MR;if(eu(e))return kR;throw VC(t,e)}_dispose(){this._strategy.dispose(this._subscription),this._latestValue=null,this._subscription=null,this._obj=null}_updateLatestValue(e,r){e===this._obj&&(this._latestValue=r,this.markForCheckOnValueUpdate&&this._ref?.markForCheck())}static \u0275fac=function(r){return new(r||t)(R(Ve,16))};static \u0275pipe=ia({name:"async",type:t,pure:!1})}return t})();var NR="mediumDate",jC=new v(""),BC=new v(""),Ig=(()=>{class t{locale;defaultTimezone;defaultOptions;constructor(e,r,i){this.locale=e,this.defaultTimezone=r,this.defaultOptions=i}transform(e,r,i,o){if(e==null||e===""||e!==e)return null;try{let a=r??this.defaultOptions?.dateFormat??NR,s=i??this.defaultOptions?.timezone??this.defaultTimezone??void 0;return FC(e,a,o||this.locale,s)}catch(a){throw VC(t,a.message)}}static \u0275fac=function(r){return new(r||t)(R(Ys,16),R(jC,24),R(BC,24))};static \u0275pipe=ia({name:"date",type:t,pure:!0})}return t})();var Jt=(()=>{class t{static \u0275fac=function(r){return new(r||t)};static \u0275mod=j({type:t});static \u0275inj=L({})}return t})();function rl(t,n){n=encodeURIComponent(n);for(let e of t.split(";")){let r=e.indexOf("="),[i,o]=r==-1?[e,""]:[e.slice(0,r),e.slice(r+1)];if(i.trim()!==n)continue;let a=o;try{a=decodeURIComponent(o)}catch{}return a.length>1&&a[0]==='"'&&a[a.length-1]==='"'&&(a=a.slice(1,-1)),a}return null}var Mg="browser";function UC(t){return t===Mg}var il=class{_doc;constructor(n){this._doc=n}manager},_u=(()=>{class t extends il{constructor(e){super(e)}supports(e){return!0}addEventListener(e,r,i,o){return e.addEventListener(r,i,o),()=>this.removeEventListener(e,r,i,o)}removeEventListener(e,r,i,o){return e.removeEventListener(r,i,o)}static \u0275fac=function(r){return new(r||t)(P(K))};static \u0275prov=re({token:t,factory:t.\u0275fac})}return t})(),wu=new v(""),Rg=(()=>{class t{_zone;_plugins;_eventNameToPlugin=new Map;constructor(e,r){this._zone=r,e.forEach(a=>{a.manager=this});let i=e.filter(a=>!(a instanceof _u));this._plugins=i.slice().reverse();let o=e.find(a=>a instanceof _u);o&&this._plugins.push(o)}addEventListener(e,r,i,o){return this._findPluginFor(r).addEventListener(e,r,i,o)}getZone(){return this._zone}_findPluginFor(e){let r=this._eventNameToPlugin.get(e);if(r)return r;if(r=this._plugins.find(o=>o.supports(e)),!r)throw new S(-5101,!1);return this._eventNameToPlugin.set(e,r),r}static \u0275fac=function(r){return new(r||t)(P(wu),P(A))};static \u0275prov=re({token:t,factory:t.\u0275fac})}return t})(),Ng="ng-app-id";function HC(t){for(let n of t)n.remove()}function zC(t,n){let e=n.createElement("style");return e.textContent=t,e}function RR(t,n,e,r){let i=t.head?.querySelectorAll(`style[${Ng}="${n}"],link[${Ng}="${n}"]`);if(!i||i.length===0)return!1;for(let o of i)o.removeAttribute(Ng),o instanceof HTMLLinkElement?r.set(o.href.slice(o.href.lastIndexOf("/")+1),{usage:0,elements:[o]}):o.textContent&&e.set(o.textContent,{usage:0,elements:[o]});return!0}function Ag(t,n){let e=n.createElement("link");return e.setAttribute("rel","stylesheet"),e.setAttribute("href",t),e}var Og=(()=>{class t{doc;appId;nonce;inline=new Map;external=new Map;hosts=new Set;constructor(e,r,i,o={}){this.doc=e,this.appId=r,this.nonce=i,RR(e,r,this.inline,this.external)&&this.hosts.add(e.head)}addStyles(e,r){for(let i of e)this.addUsage(i,this.inline,zC);r?.forEach(i=>this.addUsage(i,this.external,Ag))}removeStyles(e,r){for(let i of e)this.removeUsage(i,this.inline);r?.forEach(i=>this.removeUsage(i,this.external))}addUsage(e,r,i){let o=r.get(e);o?o.usage++:r.set(e,{usage:1,elements:[...this.hosts].map(a=>this.addElement(a,i(e,this.doc)))})}removeUsage(e,r){let i=r.get(e);i&&(i.usage--,i.usage<=0&&(HC(i.elements),r.delete(e)))}ngOnDestroy(){for(let[,{elements:e}]of[...this.inline,...this.external])HC(e);this.hosts.clear()}addHost(e){if(!this.hosts.has(e)){this.hosts.add(e);for(let[r,{elements:i}]of this.inline)i.push(this.addElement(e,zC(r,this.doc)));for(let[r,{elements:i}]of this.external)i.push(this.addElement(e,Ag(r,this.doc)))}}removeHost(e){this.hosts.delete(e);for(let r of[...this.inline.values(),...this.external.values()]){let i=[];for(let o of r.elements)o.parentNode===e?o.remove():i.push(o);r.elements=i}}addElement(e,r){return this.nonce&&r.setAttribute("nonce",this.nonce),e.appendChild(r)}static \u0275fac=function(r){return new(r||t)(P(K),P(qi),P(ri,8),P(Yi))};static \u0275prov=re({token:t,factory:t.\u0275fac})}return t})(),Tg={svg:"http://www.w3.org/2000/svg",xhtml:"http://www.w3.org/1999/xhtml",xlink:"http://www.w3.org/1999/xlink",xml:"http://www.w3.org/XML/1998/namespace",xmlns:"http://www.w3.org/2000/xmlns/",math:"http://www.w3.org/1998/Math/MathML"},Fg=/%COMP%/g;var WC="%COMP%",OR=`_nghost-${WC}`,FR=`_ngcontent-${WC}`,PR=!0,LR=new v("",{factory:()=>PR}),VR=new v("");function jR(t){return FR.replace(Fg,t)}function BR(t){return OR.replace(Fg,t)}function GC(t,n){return n.map(e=>e.replace(Fg,t))}var Pg=(()=>{class t{eventManager;sharedStylesHost;appId;removeStylesOnCompDestroy;doc;ngZone;nonce;tracingService;rendererByCompId=new Map;defaultRenderer;cssVarNamespace;constructor(e,r,i,o,a,s,l=null,c=null,d=null){this.eventManager=e,this.sharedStylesHost=r,this.appId=i,this.removeStylesOnCompDestroy=o,this.doc=a,this.ngZone=s,this.nonce=l,this.tracingService=c,this.cssVarNamespace=d??"",this.defaultRenderer=new ol(e,a,s,this.tracingService,this.cssVarNamespace)}createRenderer(e,r){if(!e||!r)return this.defaultRenderer;let i=this.getOrCreateRenderer(e,r);return i instanceof Cu?i.applyToHost(e):i instanceof al&&i.applyStyles(),i}getOrCreateRenderer(e,r){let i=this.rendererByCompId,o=i.get(r.id);if(!o){let a=this.doc,s=this.ngZone,l=this.eventManager,c=this.sharedStylesHost,d=this.removeStylesOnCompDestroy,u=this.tracingService;switch(r.encapsulation){case Pn.Emulated:o=new Cu(l,c,r,this.appId,d,a,s,u,this.cssVarNamespace);break;case Pn.ShadowDom:return new xu(l,e,r,a,s,this.nonce,u,this.cssVarNamespace,c);case Pn.ExperimentalIsolatedShadowDom:return new xu(l,e,r,a,s,this.nonce,u,this.cssVarNamespace);default:o=new al(l,c,r,d,a,s,u,this.cssVarNamespace);break}i.set(r.id,o)}return o}ngOnDestroy(){this.rendererByCompId.clear()}componentReplaced(e){this.rendererByCompId.delete(e)}static \u0275fac=function(r){return new(r||t)(P(Rg),P(Ji),P(qi),P(LR),P(K),P(A),P(ri),P(Ln,8),P(VR,8))};static \u0275prov=re({token:t,factory:t.\u0275fac})}return t})(),ol=class{eventManager;doc;ngZone;tracingService;cssVarNamespace;data=Object.create(null);throwOnSyntheticProps=!0;constructor(n,e,r,i,o=""){this.eventManager=n,this.doc=e,this.ngZone=r,this.tracingService=i,this.cssVarNamespace=o}destroy(){}destroyNode=null;createElement(n,e){return e?this.doc.createElementNS(Tg[e]||e,n):this.doc.createElement(n)}createComment(n){return this.doc.createComment(n)}createText(n){return this.doc.createTextNode(n)}appendChild(n,e){($C(n)?n.content:n).appendChild(e)}insertBefore(n,e,r){if(n){let i=$C(n)?n.content:n;if(r!=null&&r.parentNode!==i)throw new S(-5106,!1);i.insertBefore(e,r)}}removeChild(n,e){e.remove()}selectRootElement(n,e){let r=typeof n=="string"?this.doc.querySelector(n):n;if(!r)throw new S(-5104,!1);return e||(r.textContent=""),r}parentNode(n){return n.parentNode}nextSibling(n){return n.nextSibling}setAttribute(n,e,r,i){if(i){e=i+":"+e;let o=Tg[i];o?n.setAttributeNS(o,e,r):n.setAttribute(e,r)}else n.setAttribute(e,r)}removeAttribute(n,e,r){if(r){let i=Tg[r];i?n.removeAttributeNS(i,e):n.removeAttribute(`${r}:${e}`)}else n.removeAttribute(e)}addClass(n,e){n.classList.add(e)}removeClass(n,e){n.classList.remove(e)}setStyle(n,e,r,i){let o=e.startsWith("--");o&&(e=e.replace("%NS%",this.cssVarNamespace)),o||i&(Xn.DashCase|Xn.Important)?n.style.setProperty(e,r,i&Xn.Important?"important":""):n.style[e]=r}removeStyle(n,e,r){let i=e.startsWith("--");i&&(e=e.replace("%NS%",this.cssVarNamespace)),i||r&Xn.DashCase?n.style.removeProperty(e):n.style[e]=""}setProperty(n,e,r){n!=null&&(n[e]=r)}setValue(n,e){n.nodeValue=e}listen(n,e,r,i){if(typeof n=="string"&&(n=En().getGlobalEventTarget(this.doc,n),!n))throw new S(-5102,!1);let o=this.decoratePreventDefault(r);return this.tracingService?.wrapEventListener&&(o=this.tracingService.wrapEventListener(n,e,o)),this.eventManager.addEventListener(n,e,o,i)}decoratePreventDefault(n){return e=>{if(e==="__ngUnwrap__")return n;n(e)===!1&&e.preventDefault()}}};function $C(t){return t.tagName==="TEMPLATE"&&t.content!==void 0}var xu=class extends ol{hostEl;sharedStylesHost;shadowRoot;constructor(n,e,r,i,o,a,s,l,c){super(n,i,o,s,l),this.hostEl=e,this.sharedStylesHost=c,this.shadowRoot=e.attachShadow({mode:"open"}),this.sharedStylesHost&&this.sharedStylesHost.addHost(this.shadowRoot);let d=r.styles;d=GC(r.id,d).map(p=>p.replace(/%NS%/g,l));for(let p of d){let m=document.createElement("style");a&&m.setAttribute("nonce",a),m.textContent=p,this.shadowRoot.appendChild(m)}let u=r.getExternalStyles?.();if(u)for(let p of u){let m=Ag(p,i);a&&m.setAttribute("nonce",a),this.shadowRoot.appendChild(m)}}nodeOrShadowRoot(n){return n===this.hostEl?this.shadowRoot:n}appendChild(n,e){return super.appendChild(this.nodeOrShadowRoot(n),e)}insertBefore(n,e,r){return super.insertBefore(this.nodeOrShadowRoot(n),e,r)}removeChild(n,e){return super.removeChild(null,e)}parentNode(n){return this.nodeOrShadowRoot(super.parentNode(this.nodeOrShadowRoot(n)))}destroy(){this.sharedStylesHost&&this.sharedStylesHost.removeHost(this.shadowRoot)}},al=class extends ol{sharedStylesHost;removeStylesOnCompDestroy;styles;styleUrls;constructor(n,e,r,i,o,a,s,l,c){super(n,o,a,s,l),this.sharedStylesHost=e,this.removeStylesOnCompDestroy=i;let d=r.styles,u=c?GC(c,d):d;this.styles=u.map(p=>p.replace(/%NS%/g,l)),this.styleUrls=r.getExternalStyles?.(c)}applyStyles(){this.sharedStylesHost.addStyles(this.styles,this.styleUrls)}destroy(){this.removeStylesOnCompDestroy&&Vh.size===0&&this.sharedStylesHost.removeStyles(this.styles,this.styleUrls)}},Cu=class extends al{contentAttr;hostAttr;constructor(n,e,r,i,o,a,s,l,c){let d=i+"-"+r.id;super(n,e,r,o,a,s,l,c,d),this.contentAttr=jR(d),this.hostAttr=BR(d)}applyToHost(n){this.applyStyles(),this.setAttribute(n,this.hostAttr,"")}createElement(n,e){let r=super.createElement(n,e);return super.setAttribute(r,this.contentAttr,""),r}};var Su=class t extends Qs{supportsDOMEvents=!0;static makeCurrent(){vg(new t)}onAndCancel(n,e,r,i){return n.addEventListener(e,r,i),()=>{n.removeEventListener(e,r,i)}}dispatchEvent(n,e){n.dispatchEvent(e)}remove(n){n.remove()}createElement(n,e){return e=e||this.getDefaultDocument(),e.createElement(n)}createHtmlDocument(){return document.implementation.createHTMLDocument("fakeTitle")}getDefaultDocument(){return document}isElementNode(n){return n.nodeType===Node.ELEMENT_NODE}isShadowRoot(n){return n instanceof DocumentFragment}getGlobalEventTarget(n,e){return e==="window"?window:e==="document"?n:e==="body"?n.body:null}getBaseHref(n){let e=UR();return e==null?null:HR(e)}resetBaseElement(){sl=null}getUserAgent(){return window.navigator.userAgent}getCookie(n){return rl(document.cookie,n)}},sl=null;function UR(){return sl=sl||document.head.querySelector("base"),sl?sl.getAttribute("href"):null}function HR(t){return new URL(t,document.baseURI).pathname}var qC=["alt","control","meta","shift"],zR={"\b":"Backspace","	":"Tab","\x7F":"Delete","\x1B":"Escape",Del:"Delete",Esc:"Escape",Left:"ArrowLeft",Right:"ArrowRight",Up:"ArrowUp",Down:"ArrowDown",Menu:"ContextMenu",Scroll:"ScrollLock",Win:"OS"},$R={alt:t=>t.altKey,control:t=>t.ctrlKey,meta:t=>t.metaKey,shift:t=>t.shiftKey},YC=(()=>{class t extends il{constructor(e){super(e)}supports(e){return t.parseEventName(e)!=null}addEventListener(e,r,i,o){let a=t.parseEventName(r),s=t.eventCallback(a.fullKey,i,this.manager.getZone());return this.manager.getZone().runOutsideAngular(()=>En().onAndCancel(e,a.domEventName,s,o))}static parseEventName(e){let r=e.toLowerCase().split("."),i=r.shift();if(r.length===0||!(i==="keydown"||i==="keyup"))return null;let o=t._normalizeKey(r.pop()),a="",s=r.indexOf("code");if(s>-1&&(r.splice(s,1),a="code."),qC.forEach(c=>{let d=r.indexOf(c);d>-1&&(r.splice(d,1),a+=c+".")}),a+=o,r.length!=0||o.length===0)return null;let l={};return l.domEventName=i,l.fullKey=a,l}static matchEventFullKeyCode(e,r){let i=zR[e.key]||e.key,o="";return r.indexOf("code.")>-1&&(i=e.code,o="code."),i==null||!i?!1:(i=i.toLowerCase(),i===" "?i="space":i==="."&&(i="dot"),qC.forEach(a=>{if(a!==i){let s=$R[a];s(e)&&(o+=a+".")}}),o+=i,o===r)}static eventCallback(e,r,i){return o=>{t.matchEventFullKeyCode(o,e)&&i.runGuarded(()=>r(o))}}static _normalizeKey(e){return e==="esc"?"escape":e}static \u0275fac=function(r){return new(r||t)(P(K))};static \u0275prov=re({token:t,factory:t.\u0275fac})}return t})();async function Lg(t,n,e){let r=y({rootComponent:t},WR(n,e));return vC(r)}function WR(t,n){return{platformRef:n?.platformRef,appProviders:[...ZR,...t?.providers??[]],platformProviders:KR}}function GR(){Su.makeCurrent()}function qR(){return new jt}function YR(){return Ih(document),document}var KR=[{provide:Yi,useValue:Mg},{provide:bd,useValue:GR,multi:!0},{provide:K,useFactory:YR}];var ZR=[{provide:ms,useValue:"root"},{provide:jt,useFactory:qR},{provide:wu,useClass:_u,multi:!0},{provide:wu,useClass:YC,multi:!0},Pg,{provide:Ji,useClass:Og},{provide:Og,useExisting:Ji},Rg,{provide:st,useExisting:Pg},[]];var Fr=class t{headers;normalizedNames=new Map;lazyInit;lazyUpdate=null;constructor(n){n?typeof n=="string"?this.lazyInit=()=>{this.headers=new Map,n.split(`
`).forEach(e=>{let r=e.indexOf(":");if(r>0){let i=e.slice(0,r),o=e.slice(r+1).trim();this.addHeaderEntry(i,o)}})}:typeof Headers<"u"&&n instanceof Headers?(this.headers=new Map,n.forEach((e,r)=>{this.addHeaderEntry(r,e)})):this.lazyInit=()=>{this.headers=new Map,Object.entries(n).forEach(([e,r])=>{this.setHeaderEntries(e,r)})}:this.headers=new Map}has(n){return this.init(),this.headers.has(n.toLowerCase())}get(n){this.init();let e=this.headers.get(n.toLowerCase());return e&&e.length>0?e[0]:null}keys(){return this.init(),Array.from(this.normalizedNames.values())}getAll(n){return this.init(),this.headers.get(n.toLowerCase())||null}append(n,e){return this.clone({name:n,value:e,op:"a"})}set(n,e){return this.clone({name:n,value:e,op:"s"})}delete(n,e){return this.clone({name:n,value:e,op:"d"})}maybeSetNormalizedName(n,e){this.normalizedNames.has(e)||this.normalizedNames.set(e,n)}init(){this.lazyInit&&(this.lazyInit instanceof t?this.copyFrom(this.lazyInit):this.lazyInit(),this.lazyInit=null,this.lazyUpdate&&(this.lazyUpdate.forEach(n=>this.applyUpdate(n)),this.lazyUpdate=null))}copyFrom(n){n.init();for(let[e,r]of n.headers.entries())this.headers.set(e,r),this.normalizedNames.set(e,n.normalizedNames.get(e))}clone(n){let e=new t;return e.lazyInit=this.lazyInit&&this.lazyInit instanceof t?this.lazyInit:this,e.lazyUpdate=(this.lazyUpdate||[]).concat([n]),e}applyUpdate(n){let e=n.name.toLowerCase();switch(n.op){case"a":case"s":let r=n.value;if(typeof r=="string"&&(r=[r]),r.length===0)return;this.maybeSetNormalizedName(n.name,e);let i=n.op==="a"?(this.headers.get(e)||[]).slice():[];i.push(...r),this.headers.set(e,i);break;case"d":let o=n.value;if(o===void 0)this.headers.delete(e),this.normalizedNames.delete(e);else{let a=Array.isArray(o)?o:[o],s=this.headers.get(e);if(!s)return;s=s.filter(l=>a.indexOf(l)===-1),s.length===0?(this.headers.delete(e),this.normalizedNames.delete(e)):this.headers.set(e,s)}break}}addHeaderEntry(n,e){let r=n.toLowerCase();this.maybeSetNormalizedName(n,r),this.headers.has(r)?this.headers.get(r).push(e):this.headers.set(r,[e])}setHeaderEntries(n,e){let r=(Array.isArray(e)?e:[e]).map(o=>o.toString()),i=n.toLowerCase();this.headers.set(i,r),this.maybeSetNormalizedName(n,i)}forEach(n){this.init(),Array.from(this.normalizedNames.keys()).forEach(e=>n(this.normalizedNames.get(e),this.headers.get(e)))}};var Du=class{map=new Map;set(n,e){return this.map.set(n,e),this}get(n){return this.map.has(n)||this.map.set(n,n.defaultValue()),this.map.get(n)}delete(n){return this.map.delete(n),this}has(n){return this.map.has(n)}keys(){return this.map.keys()}},Iu=class{encodeKey(n){return KC(n)}encodeValue(n){return KC(n)}decodeKey(n){return decodeURIComponent(n)}decodeValue(n){return decodeURIComponent(n)}};function XR(t,n){let e=new Map;return t.length>0&&t.replace(/^\?/,"").split("&").forEach(i=>{let o=i.indexOf("="),[a,s]=o==-1?[n.decodeKey(i),""]:[n.decodeKey(i.slice(0,o)),n.decodeValue(i.slice(o+1))],l=e.get(a)||[];l.push(s),e.set(a,l)}),e}var QR=/[&+#]/g;function KC(t){return encodeURI(t).replace(QR,encodeURIComponent)}function Eu(t){return`${t}`}var Or=class t{map;encoder;updates=null;cloneFrom=null;constructor(n={}){if(this.encoder=n.encoder||new Iu,n.fromString){if(n.fromObject)throw new S(2805,!1);this.map=XR(n.fromString,this.encoder)}else n.fromObject?(this.map=new Map,Object.keys(n.fromObject).forEach(e=>{let r=n.fromObject[e],i=Array.isArray(r)?r.map(Eu):[Eu(r)];this.map.set(e,i)})):this.map=null}has(n){return this.init(),this.map.has(n)}get(n){this.init();let e=this.map.get(n);return e?e[0]:null}getAll(n){return this.init(),this.map.get(n)||null}keys(){return this.init(),Array.from(this.map.keys())}append(n,e){return this.clone({param:n,value:e,op:"a"})}appendAll(n){let e=[];return Object.keys(n).forEach(r=>{let i=n[r];Array.isArray(i)?i.forEach(o=>{e.push({param:r,value:o,op:"a"})}):e.push({param:r,value:i,op:"a"})}),this.clone(e)}set(n,e){return this.clone({param:n,value:e,op:"s"})}delete(n,e){return this.clone({param:n,value:e,op:"d"})}toString(){return this.init(),this.keys().map(n=>{let e=this.encoder.encodeKey(n);return this.map.get(n).map(r=>e+"="+this.encoder.encodeValue(r)).join("&")}).filter(n=>n!=="").join("&")}clone(n){let e=new t({encoder:this.encoder});return e.cloneFrom=this.cloneFrom||this,e.updates=(this.updates||[]).concat(n),e}init(){if(this.map===null&&(this.map=new Map),this.cloneFrom!==null){this.cloneFrom.init();for(let[n,e]of this.cloneFrom.map.entries())this.map.set(n,e);this.updates.forEach(n=>{switch(n.op){case"a":case"s":let e=n.op==="a"?(this.map.get(n.param)||[]).slice():[];e.push(Eu(n.value)),this.map.set(n.param,e);break;case"d":if(n.value!==void 0){let r=(this.map.get(n.param)||[]).slice(),i=r.indexOf(Eu(n.value));i!==-1&&r.splice(i,1),r.length>0?this.map.set(n.param,r):this.map.delete(n.param)}else{this.map.delete(n.param);break}}}),this.cloneFrom=this.updates=null}}};function JR(t){switch(t){case"DELETE":case"GET":case"HEAD":case"OPTIONS":case"JSONP":return!1;default:return!0}}function ZC(t){return typeof ArrayBuffer<"u"&&t instanceof ArrayBuffer}function XC(t){return typeof Blob<"u"&&t instanceof Blob}function QC(t){return typeof FormData<"u"&&t instanceof FormData}function eO(t){return typeof URLSearchParams<"u"&&t instanceof URLSearchParams}var Vg="Content-Type",JC="Accept",nw="text/plain",rw="application/json",tO=`${rw}, ${nw}, */*`,la=class t{url;body=null;headers;context;reportProgress=!1;reportUploadProgress=!1;reportDownloadProgress=!1;withCredentials=!1;credentials;keepalive=!1;cache;priority;mode;redirect;referrer;integrity;referrerPolicy;responseType="json";method;params;urlWithParams;transferCache;timeout;constructor(n,e,r,i){this.url=e,this.method=n.toUpperCase();let o;if(JR(this.method)||i?(this.body=r!==void 0?r:null,o=i):o=r,o){if(this.reportProgress=!!o.reportProgress,this.reportUploadProgress=!!o.reportUploadProgress,this.reportDownloadProgress=!!o.reportDownloadProgress,this.withCredentials=!!o.withCredentials,this.keepalive=!!o.keepalive,o.responseType&&(this.responseType=o.responseType),o.headers&&(this.headers=o.headers),o.context&&(this.context=o.context),o.params&&(this.params=o.params),o.priority&&(this.priority=o.priority),o.cache&&(this.cache=o.cache),o.credentials&&(this.credentials=o.credentials),typeof o.timeout=="number"){if(o.timeout<1||!Number.isInteger(o.timeout))throw new S(2822,"");this.timeout=o.timeout}o.mode&&(this.mode=o.mode),o.redirect&&(this.redirect=o.redirect),o.integrity&&(this.integrity=o.integrity),o.referrer!==void 0&&(this.referrer=o.referrer),o.referrerPolicy&&(this.referrerPolicy=o.referrerPolicy),this.transferCache=o.transferCache}if(this.headers??=new Fr,this.context??=new Du,!this.params)this.params=new Or,this.urlWithParams=e;else{let a=this.params.toString();if(a.length===0)this.urlWithParams=e;else{let s=e,l="",c=e.indexOf("#");c!==-1&&(l=e.substring(c),s=e.substring(0,c));let d=s.indexOf("?"),u=d===-1?"?":d<s.length-1?"&":"";this.urlWithParams=s+u+a+l}}}serializeBody(){return this.body===null?null:typeof this.body=="string"||ZC(this.body)||XC(this.body)||QC(this.body)||eO(this.body)?this.body:this.body instanceof Or?this.body.toString():typeof this.body=="object"||typeof this.body=="boolean"||Array.isArray(this.body)?JSON.stringify(this.body):this.body.toString()}detectContentTypeHeader(){return this.body===null||QC(this.body)?null:XC(this.body)?this.body.type||null:ZC(this.body)?null:typeof this.body=="string"?nw:this.body instanceof Or?"application/x-www-form-urlencoded;charset=UTF-8":typeof this.body=="object"||typeof this.body=="number"||typeof this.body=="boolean"?rw:null}clone(n={}){let e=n.method||this.method,r=n.url||this.url,i=n.responseType||this.responseType,o=n.keepalive??this.keepalive,a=n.priority||this.priority,s=n.cache||this.cache,l=n.mode||this.mode,c=n.redirect||this.redirect,d=n.credentials||this.credentials,u=n.referrer??this.referrer,p=n.integrity||this.integrity,m=n.referrerPolicy||this.referrerPolicy,g=n.transferCache??this.transferCache,C=n.timeout??this.timeout,E=n.body!==void 0?n.body:this.body,Y=n.withCredentials??this.withCredentials,oe=n.reportProgress??this.reportProgress,nt=n.reportUploadProgress??this.reportUploadProgress,yi=n.reportDownloadProgress??this.reportDownloadProgress,Hn=n.headers||this.headers,_i=n.params||this.params,xi=n.context??this.context;return n.setHeaders!==void 0&&(Hn=Object.keys(n.setHeaders).reduce((Ur,zn)=>Ur.set(zn,n.setHeaders[zn]),Hn)),n.setParams&&(_i=Object.keys(n.setParams).reduce((Ur,zn)=>Ur.set(zn,n.setParams[zn]),_i)),new t(e,r,E,{params:_i,headers:Hn,context:xi,reportProgress:oe,reportUploadProgress:nt,reportDownloadProgress:yi,responseType:i,withCredentials:Y,transferCache:g,keepalive:o,cache:s,priority:a,timeout:C,mode:l,redirect:c,credentials:d,referrer:u,integrity:p,referrerPolicy:m})}},io=(function(t){return t[t.Sent=0]="Sent",t[t.UploadProgress=1]="UploadProgress",t[t.ResponseHeader=2]="ResponseHeader",t[t.DownloadProgress=3]="DownloadProgress",t[t.Response=4]="Response",t[t.User=5]="User",t})(io||{}),ca=class{headers;status;statusText;url;ok;type;redirected;responseType;constructor(n,e=200,r="OK"){this.headers=n.headers||new Fr,this.status=n.status!==void 0?n.status:e,this.statusText=n.statusText||r,this.url=n.url||null,this.redirected=n.redirected,this.responseType=n.responseType,this.ok=this.status>=200&&this.status<300}},Mu=class t extends ca{constructor(n={}){super(n)}type=io.ResponseHeader;clone(n={}){return new t({headers:n.headers||this.headers,status:n.status!==void 0?n.status:this.status,statusText:n.statusText||this.statusText,url:n.url||this.url||void 0})}},ll=class t extends ca{body;constructor(n={}){super(n),this.body=n.body!==void 0?n.body:null}type=io.Response;clone(n={}){return new t({body:n.body!==void 0?n.body:this.body,headers:n.headers||this.headers,status:n.status!==void 0?n.status:this.status,statusText:n.statusText||this.statusText,url:n.url||this.url||void 0,redirected:n.redirected??this.redirected,responseType:n.responseType??this.responseType})}},ro=class extends ca{name="HttpErrorResponse";message;error;ok=!1;constructor(n){super(n,0,"Unknown Error"),this.status>=200&&this.status<300?this.message=`Http failure during parsing for ${n.url||"(unknown url)"}`:this.message=`Http failure response for ${n.url||"(unknown url)"}: ${n.status} ${n.statusText}`,this.error=n.error||null}},nO=200;var rO=/^\)\]\}',?\n/,R6=1024*1024,iw=new v("",{factory:()=>null}),ku=(()=>{class t{fetchImpl=f(Bg,{optional:!0})?.fetch??((...e)=>globalThis.fetch(...e));ngZone=f(A);destroyRef=f(dt);maxResponseSize=f(iw);handle(e){return new ne(r=>{let i=new AbortController,o=!1,a={next:l=>{l.type===io.Response&&(o=!0),r.next(l)},error:l=>{o=!0,r.error(l)},complete:()=>{o=!0,r.complete()}};this.doRequest(e,i.signal,a).then(Ug,l=>a.error(new ro({error:l})));let s;return e.timeout&&(s=this.ngZone.runOutsideAngular(()=>setTimeout(()=>{i.signal.aborted||i.abort(new DOMException("signal timed out","TimeoutError"))},e.timeout))),()=>{s!==void 0&&clearTimeout(s),!o&&!i.signal.aborted&&i.abort()}})}async doRequest(e,r,i){let o=this.createRequestInit(e),a;try{let E=this.ngZone.runOutsideAngular(()=>this.fetchImpl(e.urlWithParams,y({signal:r},o)));iO(E),i.next({type:io.Sent}),a=await E}catch(E){i.error(new ro({error:E,status:E.status??0,statusText:E.statusText,url:e.urlWithParams,headers:E.headers}));return}let s=new Fr(a.headers),l=a.statusText,c=a.url||e.urlWithParams,d=a.status,u=null,p=e.reportProgress||e.reportDownloadProgress;if(p&&i.next(new Mu({headers:s,status:d,statusText:l,url:c})),a.body){let E=a.headers.get(Vg)??"",Y=a.headers.get("content-length"),oe=Y!==null?Number(Y):NaN;this.maxResponseSize!==null&&Number.isFinite(oe)&&oe>this.maxResponseSize&&(await a.body.cancel(),ew(this.maxResponseSize));let nt=[],yi=a.body.getReader(),Hn=0,_i,xi,Ur=typeof Zone<"u"&&Zone.current,zn=!1;if(await this.ngZone.runOutsideAngular(async()=>{for(;;){if(this.destroyRef.destroyed){await yi.cancel(),zn=!0;break}let{done:Ee,value:w}=await yi.read();if(Ee)break;if(nt.push(w),Hn+=w.length,this.maxResponseSize!==null&&Hn>this.maxResponseSize&&(await yi.cancel(),ew(this.maxResponseSize)),p){xi=e.responseType==="text"?(xi??"")+(_i??=tw(E)).decode(w,{stream:!0}):void 0;let Me=()=>i.next({type:io.DownloadProgress,total:Number.isFinite(oe)?oe:void 0,loaded:Hn,partialText:xi});Ur?Ur.run(Me):Me()}}}),zn){i.complete();return}let le=this.concatChunks(nt,Hn);try{u=this.parseBody(e,le,E,d)}catch(Ee){i.error(new ro({error:Ee,headers:new Fr(a.headers),status:a.status,statusText:a.statusText,url:a.url||e.urlWithParams}));return}}d===0&&(d=u?nO:0);let m=d>=200&&d<300,g=a.redirected,C=a.type;m?(i.next(new ll({body:u,headers:s,status:d,statusText:l,url:c,redirected:g,responseType:C})),i.complete()):i.error(new ro({error:u,headers:s,status:d,statusText:l,url:c,redirected:g,responseType:C}))}parseBody(e,r,i,o){switch(e.responseType){case"json":let a=new TextDecoder().decode(r).replace(rO,"");if(a==="")return null;try{return JSON.parse(a)}catch(s){if(o<200||o>=300)return a;throw s}case"text":return tw(i).decode(r);case"blob":return new Blob([r],{type:i});case"arraybuffer":return r.buffer}}createRequestInit(e){if(e.reportUploadProgress)throw new S(2824,!1);let r={},i;if(i=e.credentials,e.withCredentials&&(i="include"),e.headers.forEach((o,a)=>r[o]=a.join(",")),e.headers.has(JC)||(r[JC]=tO),!e.headers.has(Vg)){let o=e.detectContentTypeHeader();o!==null&&(r[Vg]=o)}return{body:e.serializeBody(),method:e.method,headers:r,credentials:i,keepalive:e.keepalive,cache:e.cache,priority:e.priority,mode:e.mode,redirect:e.redirect,referrer:e.referrer,integrity:e.integrity,referrerPolicy:e.referrerPolicy}}concatChunks(e,r){let i=new Uint8Array(r),o=0;for(let a of e)i.set(a,o),o+=a.length;return i}static \u0275fac=function(r){return new(r||t)};static \u0275prov=M({token:t,factory:t.\u0275fac})}return t})(),Bg=class{};function Ug(){}function iO(t){t.then(Ug,Ug)}function ew(t){throw new S(-2825,!1)}var oO=/charset=\s*["']?([^;"'\s]+)["']?/i;function tw(t){let n=t.match(oO);if(n!==null)try{return new TextDecoder(n[1])}catch{}return new TextDecoder}var aO=new v("",{factory:()=>!0}),sO="XSRF-TOKEN",lO=new v("",{factory:()=>sO}),cO="X-XSRF-TOKEN",dO=new v("",{factory:()=>cO}),uO=(()=>{class t{cookieName=f(lO);doc=f(K);lastCookieString="";lastToken=null;parseCount=0;getToken(){let e=this.doc.cookie||"";return e!==this.lastCookieString&&(this.parseCount++,this.lastToken=rl(e,this.cookieName),this.lastCookieString=e),this.lastToken}static \u0275fac=function(r){return new(r||t)};static \u0275prov=M({token:t,factory:t.\u0275fac})}return t})(),ow=(()=>{class t{static \u0275fac=function(r){return new(r||t)};static \u0275prov=re({token:t,factory:function(r){let i=null;return r?i=new(r||t):i=P(uO),i},providedIn:"root"})}return t})();function aw(t,n){if(!f(aO)||t.method==="GET"||t.method==="HEAD")return n(t);try{let i=f(aa).href,{origin:o}=new URL(i),{origin:a}=new URL(t.url,o);if(o!==a)return n(t)}catch{return n(t)}let e=f(ow).getToken(),r=f(dO);return e!=null&&!t.headers.has(r)&&(t=t.clone({headers:t.headers.set(r,e)})),n(t)}function fO(t,n){return n(t)}function mO(t,n,e){return(r,i)=>ut(e,()=>n(r,o=>t(o,i)))}var sw=new v("",{factory:()=>[aw]}),lw=new v(""),cw=new v("",{factory:()=>!0});var Hg=(()=>{class t{static \u0275fac=function(r){return new(r||t)};static \u0275prov=re({token:t,factory:function(r){let i=null;return r?i=new(r||t):i=P(ku),i},providedIn:"root"})}return t})();var Nu=(()=>{class t{backend;injector;chain=null;pendingTasks=f(Cs);contributeToStability=f(cw);constructor(e,r){this.backend=e,this.injector=r}handle(e){if(this.chain===null){let i=this.injector.get(Tu,null,{skipSelf:!0}),o=i!==null&&this.backend===i,a=this.injector.get(lw,[],o?{self:!0}:void 0),s=Array.from(new Set([...this.injector.get(sw),...a]));this.chain=s.reduceRight((l,c)=>mO(l,c,this.injector),fO)}let r=this.chain;if(this.contributeToStability){let i=this.pendingTasks.add();return te(()=>r(e,o=>this.backend.handle(o))).pipe(Ai(i))}else return te(()=>r(e,i=>this.backend.handle(i)))}static \u0275fac=function(r){return new(r||t)(P(Hg),P(Re))};static \u0275prov=re({token:t,factory:t.\u0275fac,providedIn:"root"})}return t})(),Tu=(()=>{class t{static \u0275fac=function(r){return new(r||t)};static \u0275prov=re({token:t,factory:function(r){let i=null;return r?i=new(r||t):i=P(Nu),i},providedIn:"root"})}return t})();function jg(t,n){return y({body:n},t)}var da=(()=>{class t{handler;constructor(e){this.handler=e}request(e,r,i={}){let o;if(e instanceof la)o=e;else{let l;i.headers instanceof Fr?l=i.headers:l=new Fr(i.headers);let c;i.params&&(i.params instanceof Or?c=i.params:c=new Or({fromObject:i.params})),o=new la(e,r,i.body!==void 0?i.body:null,{headers:l,context:i.context,params:c,reportProgress:i.reportProgress,reportUploadProgress:i.reportUploadProgress,reportDownloadProgress:i.reportDownloadProgress,responseType:i.responseType||"json",withCredentials:i.withCredentials,transferCache:i.transferCache,keepalive:i.keepalive,priority:i.priority,cache:i.cache,mode:i.mode,redirect:i.redirect,credentials:i.credentials,referrer:i.referrer,referrerPolicy:i.referrerPolicy,integrity:i.integrity,timeout:i.timeout})}let a=G(o).pipe(Ti(l=>this.handler.handle(l)));if(e instanceof la||i.observe==="events")return a;let s=a.pipe(we(l=>l instanceof ll));switch(i.observe||"body"){case"body":switch(o.responseType){case"arraybuffer":return s.pipe(ce(l=>{if(l.body!==null&&!(l.body instanceof ArrayBuffer))throw new S(2806,!1);return l.body}));case"blob":return s.pipe(ce(l=>{if(l.body!==null&&!(l.body instanceof Blob))throw new S(2807,!1);return l.body}));case"text":return s.pipe(ce(l=>{if(l.body!==null&&typeof l.body!="string")throw new S(2808,!1);return l.body}));default:return s.pipe(ce(l=>l.body))}case"response":return s;default:throw new S(2809,!1)}}delete(e,r={}){return this.request("DELETE",e,r)}get(e,r={}){return this.request("GET",e,r)}head(e,r={}){return this.request("HEAD",e,r)}jsonp(e,r){return this.request("JSONP",e,{params:new Or().append(r,"JSONP_CALLBACK"),observe:"body",responseType:"json"})}options(e,r={}){return this.request("OPTIONS",e,r)}patch(e,r,i={}){return this.request("PATCH",e,jg(i,r))}post(e,r,i={}){return this.request("POST",e,jg(i,r))}put(e,r,i={}){return this.request("PUT",e,jg(i,r))}static \u0275fac=function(r){return new(r||t)(P(Tu))};static \u0275prov=re({token:t,factory:t.\u0275fac,providedIn:"root"})}return t})();function zg(...t){let n=[da,ku,Nu,{provide:Tu,useExisting:Nu},{provide:Hg,useFactory:()=>f(ku)},{provide:sw,useValue:aw,multi:!0}];for(let e of t)n.push(...e.\u0275providers);return yr(n)}var uw=(()=>{class t{_doc;constructor(e){this._doc=e}getTitle(){return this._doc.title}setTitle(e){this._doc.title=e||""}static \u0275fac=function(r){return new(r||t)(P(K))};static \u0275prov=re({token:t,factory:t.\u0275fac,providedIn:"root"})}return t})();var cl=(()=>{class t{static \u0275fac=function(r){return new(r||t)};static \u0275prov=re({token:t,factory:function(r){let i=null;return r?i=new(r||t):i=P(pO),i},providedIn:"root"})}return t})(),pO=(()=>{class t extends cl{_doc=f(K);sanitize(e,r){if(r==null)return null;switch(e){case Se.NONE:return r;case Se.HTML:return Ir(r,"HTML")?an(r):Oh(this._doc,String(r)).toString();case Se.STYLE:return Ir(r,"Style")?an(r):r;case Se.SCRIPT:if(Ir(r,"Script"))return an(r);throw new S(5200,!1);case Se.URL:return Ir(r,"URL")?an(r):Ps(String(r));case Se.RESOURCE_URL:if(Ir(r,"ResourceURL"))return an(r);throw new S(-5201,!1);default:throw new S(5202,!1)}}bypassSecurityTrustHtml(e){return kh(e)}bypassSecurityTrustStyle(e){return Nh(e)}bypassSecurityTrustScript(e){return Th(e)}bypassSecurityTrustUrl(e){return Ah(e)}bypassSecurityTrustResourceUrl(e){return Rh(e)}static \u0275fac=function(r){return new(r||t)};static \u0275prov=M({token:t,factory:t.\u0275fac})}return t})();var ae="primary",wl=Symbol("RouteTitle"),Kg=class{params;constructor(n){this.params=n||{}}has(n){return Object.hasOwn(this.params,n)}get(n){if(this.has(n)){let e=this.params[n];return Array.isArray(e)?e[0]:e}return null}getAll(n){if(this.has(n)){let e=this.params[n];return Array.isArray(e)?e:[e]}return[]}get keys(){return Object.keys(this.params)}};function ao(t){return new Kg(t)}function $g(t,n,e){for(let r=0;r<t.length;r++){let i=t[r],o=n[r];if(i[0]===":")e[i.substring(1)]=o;else if(i!==o.path)return!1}return!0}function _w(t,n,e){let r=e.path.split("/"),i=r.indexOf("**");if(i===-1){if(r.length>t.length||e.pathMatch==="full"&&(n.hasChildren()||r.length<t.length))return null;let l={},c=t.slice(0,r.length);return $g(r,c,l)?{consumed:c,posParams:l}:null}if(i!==r.lastIndexOf("**"))return null;let o=r.slice(0,i),a=r.slice(i+1);if(o.length+a.length>t.length||e.pathMatch==="full"&&n.hasChildren()&&e.path!=="**")return null;let s={};return!$g(o,t.slice(0,o.length),s)||!$g(a,t.slice(t.length-a.length),s)?null:{consumed:t,posParams:s}}function Lu(t){return new Promise((n,e)=>{t.pipe(pr()).subscribe({next:r=>n(r),error:r=>e(r)})})}function gO(t,n){if(t.length!==n.length)return!1;for(let e=0;e<t.length;++e)if(!rr(t[e],n[e]))return!1;return!0}function rr(t,n){let e=t?Zg(t):void 0,r=n?Zg(n):void 0;if(!e||!r||e.length!=r.length)return!1;let i;for(let o=0;o<e.length;o++)if(i=e[o],!xw(t[i],n[i]))return!1;return!0}function Zg(t){return[...Object.keys(t),...Object.getOwnPropertySymbols(t)]}function xw(t,n){if(Array.isArray(t)&&Array.isArray(n)){if(t.length!==n.length)return!1;let e=[...t].sort(),r=[...n].sort();return e.every((i,o)=>r[o]===i)}else return t===n}function bO(t){return t.length>0?t[t.length-1]:null}function Sl(t){return Ja(t)?t:Jn(t)?He(Promise.resolve(t)):G(t)}function Cw(t){return Ja(t)?Lu(t):Promise.resolve(t)}var vO={exact:Sw,subset:Ew},ww={exact:yO,subset:_O,ignored:()=>!0},db={paths:"exact",fragment:"ignored",matrixParams:"ignored",queryParams:"exact"},ha={paths:"subset",fragment:"ignored",matrixParams:"ignored",queryParams:"subset"};function ub(t,n,e){let r=t instanceof Ht?t:n.parseUrl(t);return gt(()=>Vu(n.lastSuccessfulNavigation()?.finalUrl??new Ht,r,e))}function Vu(t,n,e){let r=y(y({},ha),e||{});return vO[r.paths](t.root,n.root,r.matrixParams)&&ww[r.queryParams](t.queryParams,n.queryParams)&&!(r.fragment==="exact"&&t.fragment!==n.fragment)}function yO(t,n){return rr(t,n)}function Sw(t,n,e){if(!oo(t.segments,n.segments)||!Ou(t.segments,n.segments,e)||t.numberOfChildren!==n.numberOfChildren)return!1;for(let r in n.children)if(!t.children[r]||!Sw(t.children[r],n.children[r],e))return!1;return!0}function _O(t,n){return Object.keys(n).length<=Object.keys(t).length&&Object.keys(n).every(e=>xw(t[e],n[e]))}function Ew(t,n,e){return Dw(t,n,n.segments,e)}function Dw(t,n,e,r){if(t.segments.length>e.length){let i=t.segments.slice(0,e.length);return!(!oo(i,e)||n.hasChildren()||!Ou(i,e,r))}else if(t.segments.length===e.length){if(!oo(t.segments,e)||!Ou(t.segments,e,r))return!1;for(let i in n.children)if(!t.children[i]||!Ew(t.children[i],n.children[i],r))return!1;return!0}else{let i=e.slice(0,t.segments.length),o=e.slice(t.segments.length);return!oo(t.segments,i)||!Ou(t.segments,i,r)||!t.children[ae]?!1:Dw(t.children[ae],n,o,r)}}function Ou(t,n,e){return n.every((r,i)=>ww[e](t[i].parameters,r.parameters))}var Ht=class{root;queryParams;fragment;_queryParamMap;constructor(n=new Ie([],{}),e={},r=null){this.root=n,this.queryParams=e,this.fragment=r}get queryParamMap(){return this._queryParamMap??=ao(this.queryParams),this._queryParamMap}toString(){return SO.serialize(this)}},Ie=class{segments;children;parent=null;constructor(n,e){this.segments=n,this.children=e,Object.values(e).forEach(r=>r.parent=this)}hasChildren(){return this.numberOfChildren>0}get numberOfChildren(){return Object.keys(this.children).length}toString(){return Fu(this)}},si=class{path;parameters;_parameterMap;constructor(n,e){this.path=n,this.parameters=e}get parameterMap(){return this._parameterMap??=ao(this.parameters),this._parameterMap}toString(){return Mw(this)}};function xO(t,n){return oo(t,n)&&t.every((e,r)=>rr(e.parameters,n[r].parameters))}function oo(t,n){return t.length!==n.length?!1:t.every((e,r)=>e.path===n[r].path)}function CO(t,n){let e=[];return Object.entries(t.children).forEach(([r,i])=>{r===ae&&(e=e.concat(n(i,r)))}),Object.entries(t.children).forEach(([r,i])=>{r!==ae&&(e=e.concat(n(i,r)))}),e}var _a=(()=>{class t{static \u0275fac=function(r){return new(r||t)};static \u0275prov=M({token:t,factory:()=>new li})}return t})(),li=class{parse(n){let e=new Qg(n);return new Ht(e.parseRootSegment(),e.parseQueryParams(),e.parseFragment())}serialize(n){let e=`/${ua(n.root,!0)}`;wO(e)&&(e="/");let r=MO(n.queryParams),i=typeof n.fragment=="string"?`#${DO(n.fragment)}`:"";return`${e}${r}${i}`}},mw="http://fake";function wO(t){try{let n=new URL(t,mw);return n.origin!==mw||n.pathname.startsWith("//")}catch{return!0}}var SO=new li;function Fu(t){return t.segments.map(n=>Mw(n)).join("/")}function ua(t,n){if(!t.hasChildren())return Fu(t);if(n){let e=t.children[ae]?ua(t.children[ae],!1):"",r=[];return Object.entries(t.children).forEach(([i,o])=>{i!==ae&&r.push(`${i}:${ua(o,!1)}`)}),r.length>0?`${e}(${r.join("//")})`:e}else{if(Object.keys(t.children).length===1&&t.children[ae]!=null)return`${Fu(t)}/${ua(t.children[ae],!1)}`;let e=CO(t,(r,i)=>i===ae?[EO(ua(t.children[ae],!1))]:[`${i}:${ua(r,!1)}`]);return`${Fu(t)}/(${e.join("//")})`}}function EO(t){return t.replace(kw,n=>n.replace(/:/g,"%3A"))}function Iw(t){return encodeURIComponent(t).replace(/%40/g,"@").replace(/%3A/gi,":").replace(/%24/g,"$").replace(/%2C/gi,",")}function Au(t){return Iw(t).replace(/%3B/gi,";")}function DO(t){return encodeURI(t)}function Xg(t){return Iw(t).replace(/\(/g,"%28").replace(/\)/g,"%29").replace(/%26/gi,"&")}function Pu(t){return decodeURIComponent(t)}function pw(t){return Pu(t.replace(/\+/g,"%20"))}function Mw(t){return`${Xg(t.path)}${IO(t.parameters)}`}function IO(t){return Object.entries(t).map(([n,e])=>`;${Xg(n)}=${Xg(e)}`).join("")}function MO(t){let n=Object.entries(t).map(([e,r])=>Array.isArray(r)?r.map(i=>`${Au(e)}=${Au(i)}`).join("&"):`${Au(e)}=${Au(r)}`).filter(e=>e);return n.length?`?${n.join("&")}`:""}var Wg=1073741824;function ju(t,n,e){Number(n)>=32&&!Object.hasOwn(t,Wg)&&(t[Wg]=e,delete t[Wg]),t[n]=e}var kw=/^[^\/()?;#]+/;function Gg(t){let n=t.match(kw);return n?n[0]:""}var kO=/^[^\/()?;=#]+/;function NO(t){let n=t.match(kO);return n?n[0]:""}var TO=/^[^=?&#]+/;function AO(t){let n=t.match(TO);return n?n[0]:""}var RO=/^[^&#]+/;function OO(t){let n=t.match(RO);return n?n[0]:""}var Qg=class{url;remaining;constructor(n){this.url=n,this.remaining=n}parseRootSegment(){for(;this.consumeOptional("/"););return this.remaining===""||this.peekStartsWith("?")||this.peekStartsWith("#")?new Ie([],{}):new Ie([],this.parseChildren())}parseQueryParams(){let n={};if(this.consumeOptional("?"))do this.parseQueryParam(n);while(this.consumeOptional("&"));return n}parseFragment(){return this.consumeOptional("#")?decodeURIComponent(this.remaining):null}parseChildren(n=0){if(n>50)throw new S(4010,!1);if(this.remaining==="")return{};this.consumeOptional("/");let e=[];for(this.peekStartsWith("(")||e.push(this.parseSegment());this.peekStartsWith("/")&&!this.peekStartsWith("//")&&!this.peekStartsWith("/(");)this.capture("/"),e.push(this.parseSegment());let r={};this.peekStartsWith("/(")&&(this.capture("/"),r=this.parseParens(!0,n));let i={};return this.peekStartsWith("(")&&(i=this.parseParens(!1,n)),(e.length>0||Object.keys(r).length>0)&&(i[ae]=new Ie(e,r)),i}parseSegment(){let n=Gg(this.remaining);if(n===""&&this.peekStartsWith(";"))throw new S(4009,!1);return this.capture(n),new si(Pu(n),this.parseMatrixParams())}parseMatrixParams(){let n={};for(;this.consumeOptional(";");)this.parseParam(n);return n}parseParam(n){let e=NO(this.remaining);if(!e)return;this.capture(e);let r="";if(this.consumeOptional("=")){let i=Gg(this.remaining);i&&(r=i,this.capture(r))}ju(n,Pu(e),Pu(r))}parseQueryParam(n){let e=AO(this.remaining);if(!e)return;this.capture(e);let r="";if(this.consumeOptional("=")){let a=OO(this.remaining);a&&(r=a,this.capture(r))}let i=pw(e),o=pw(r);if(Object.hasOwn(n,i)){let a=n[i];Array.isArray(a)||(a=[a],n[i]=a),a.push(o)}else n[i]=o}parseParens(n,e){let r=Object.create(null);for(this.capture("(");!this.consumeOptional(")")&&this.remaining.length>0;){let i=Gg(this.remaining),o=this.remaining[i.length];if(o!=="/"&&o!==")"&&o!==";")throw new S(4010,!1);let a;i.indexOf(":")>-1?(a=i.slice(0,i.indexOf(":")),this.capture(a),this.capture(":")):n&&(a=ae);let s=this.parseChildren(e+1),l=Object.keys(s).length===1&&s[ae]?s[ae]:new Ie([],s);ju(r,a??ae,l),this.consumeOptional("//")}return r}peekStartsWith(n){return this.remaining.startsWith(n)}consumeOptional(n){return this.peekStartsWith(n)?(this.remaining=this.remaining.substring(n.length),!0):!1}capture(n){if(!this.consumeOptional(n))throw new S(4011,!1)}};function Nw(t){return t.segments.length>0?new Ie([],{[ae]:t}):t}function Tw(t){let n=Object.create(null);for(let[r,i]of Object.entries(t.children)){let o=Tw(i);if(r===ae&&o.segments.length===0&&o.hasChildren())for(let[a,s]of Object.entries(o.children))ju(n,a,s);else(o.segments.length>0||o.hasChildren())&&ju(n,r,o)}let e=new Ie(t.segments,n);return FO(e)}function FO(t){if(t.numberOfChildren===1&&t.children[ae]){let n=t.children[ae];return new Ie(t.segments.concat(n.segments),n.children)}return t}function ci(t){return t instanceof Ht}function Aw(t,n,e=null,r=null,i=new li){let o=Rw(t);return Ow(o,n,e,r,i)}function Rw(t){let n;function e(o){let a={};for(let l of o.children){let c=e(l);a[l.outlet]=c}let s=new Ie(o.url,a);return o===t&&(n=s),s}let r=e(t.root),i=Nw(r);return n??i}function Ow(t,n,e,r,i){let o=t;for(;o.parent;)o=o.parent;if(n.length===0)return qg(o,o,o,e,r,i);let a=PO(n);if(a.toRoot())return qg(o,o,new Ie([],{}),e,r,i);let s=LO(a,o,t),l=s.processChildren?ul(s.segmentGroup,s.index,a.commands):Pw(s.segmentGroup,s.index,a.commands);return qg(o,s.segmentGroup,l,e,r,i)}function Bu(t){return typeof t=="object"&&t!=null&&!t.outlets&&!t.segmentPath}function hl(t){return typeof t=="object"&&t!=null&&t.outlets}function hw(t,n,e){t||="\u0275";let r=new Ht;return r.queryParams={[t]:n},e.parse(e.serialize(r)).queryParams[t]}function qg(t,n,e,r,i,o){let a={};for(let[c,d]of Object.entries(r??{}))d!=null&&(a[c]=Array.isArray(d)?d.map(u=>hw(c,u,o)):hw(c,d,o));let s;t===n?s=e:s=Fw(t,n,e);let l=Nw(Tw(s));return new Ht(l,a,i)}function Fw(t,n,e){let r=Object.create(null);return Object.entries(t.children).forEach(([i,o])=>{o===n?r[i]=e:r[i]=Fw(o,n,e)}),new Ie(t.segments,r)}var Uu=class{isAbsolute;numberOfDoubleDots;commands;constructor(n,e,r){if(this.isAbsolute=n,this.numberOfDoubleDots=e,this.commands=r,n&&r.length>0&&Bu(r[0]))throw new S(4003,!1);let i=r.find(hl);if(i&&i!==bO(r))throw new S(4004,!1)}toRoot(){return this.isAbsolute&&this.commands.length===1&&this.commands[0]=="/"}};function PO(t){if(typeof t[0]=="string"&&t.length===1&&t[0]==="/")return new Uu(!0,0,t);let n=0,e=!1,r=t.reduce((i,o,a)=>{if(typeof o=="object"&&o!=null){if(o.outlets){let s={};return Object.entries(o.outlets).forEach(([l,c])=>{s[l]=typeof c=="string"?c.split("/"):c}),[...i,{outlets:s}]}if(o.segmentPath)return[...i,o.segmentPath]}return typeof o!="string"?[...i,o]:a===0?(o.split("/").forEach((s,l)=>{l==0&&s==="."||(l==0&&s===""?e=!0:s===".."?n++:s!=""&&i.push(s))}),i):[...i,o]},[]);return new Uu(e,n,r)}var ma=class{segmentGroup;processChildren;index;constructor(n,e,r){this.segmentGroup=n,this.processChildren=e,this.index=r}};function LO(t,n,e){if(t.isAbsolute)return new ma(n,!0,0);if(!e)return new ma(n,!1,NaN);if(e.parent===null)return new ma(e,!0,0);let r=Bu(t.commands[0])?0:1,i=e.segments.length-1+r;return VO(e,i,t.numberOfDoubleDots)}function VO(t,n,e){let r=t,i=n,o=e;for(;o>i;){if(o-=i,r=r.parent,!r)throw new S(4005,!1);i=r.segments.length}return new ma(r,!1,i-o)}function jO(t){return hl(t[0])?t[0].outlets:{[ae]:t}}function Pw(t,n,e){if(t??=new Ie([],{}),t.segments.length===0&&t.hasChildren())return ul(t,n,e);let r=BO(t,n,e),i=e.slice(r.commandIndex);if(r.match&&r.pathIndex<t.segments.length){let o=new Ie(t.segments.slice(0,r.pathIndex),{});return o.children[ae]=new Ie(t.segments.slice(r.pathIndex),t.children),ul(o,0,i)}else return r.match&&i.length===0?new Ie(t.segments,{}):r.match&&!t.hasChildren()?Jg(t,n,e):r.match?ul(t,0,i):Jg(t,n,e)}function ul(t,n,e){if(e.length===0)return new Ie(t.segments,{});{let r=jO(e),i=Object.create(null);if(Object.keys(r).some(o=>o!==ae)&&t.children[ae]&&t.numberOfChildren===1&&t.children[ae].segments.length===0){let o=ul(t.children[ae],n,e);return new Ie(t.segments,o.children)}return Object.entries(r).forEach(([o,a])=>{typeof a=="string"&&(a=[a]),a!==null&&(i[o]=Pw(t.children[o],n,a))}),Object.entries(t.children).forEach(([o,a])=>{r[o]===void 0&&(i[o]=a)}),new Ie(t.segments,i)}}function BO(t,n,e){let r=0,i=n,o={match:!1,pathIndex:0,commandIndex:0};for(;i<t.segments.length;){if(r>=e.length)return o;let a=t.segments[i],s=e[r];if(hl(s))break;let l=`${s}`,c=r<e.length-1?e[r+1]:null;if(i>0&&l===void 0)break;if(l&&c&&typeof c=="object"&&c.outlets===void 0){if(!bw(l,c,a))return o;r+=2}else{if(!bw(l,{},a))return o;r++}i++}return{match:!0,pathIndex:i,commandIndex:r}}function Jg(t,n,e){let r=t.segments.slice(0,n),i=0;for(;i<e.length;){let o=e[i];if(hl(o)){let l=UO(o.outlets);return new Ie(r,l)}if(i===0&&Bu(e[0])){let l=t.segments[n];r.push(new si(l.path,gw(e[0]))),i++;continue}let a=hl(o)?o.outlets[ae]:`${o}`,s=i<e.length-1?e[i+1]:null;a&&s&&Bu(s)?(r.push(new si(a,gw(s))),i+=2):(r.push(new si(a,{})),i++)}return new Ie(r,{})}function UO(t){let n={};return Object.entries(t).forEach(([e,r])=>{typeof r=="string"&&(r=[r]),r!==null&&(n[e]=Jg(new Ie([],{}),0,r))}),n}function gw(t){let n={};return Object.entries(t).forEach(([e,r])=>n[e]=`${r}`),n}function bw(t,n,e){return t==e.path&&rr(n,e.parameters)}var Hu=class{rootInjector;outlet=null;route=null;children;attachRef=null;get injector(){return this.route?.snapshot._environmentInjector??this.rootInjector}constructor(n){this.rootInjector=n,this.children=new so(this.rootInjector)}resetChildren(){this.children=new so(this.rootInjector)}},so=(()=>{class t{rootInjector;contexts=new Map;constructor(e){this.rootInjector=e}onChildOutletCreated(e,r){let i=this.getOrCreateContext(e);i.outlet=r,this.contexts.set(e,i)}onChildOutletDestroyed(e){let r=this.getContext(e);r&&(r.outlet=null,r.attachRef=null)}onOutletDeactivated(){let e=this.contexts;return this.contexts=new Map,e}onOutletReAttached(e){this.contexts=e}getOrCreateContext(e){let r=this.getContext(e);return r||(r=new Hu(this.rootInjector),this.contexts.set(e,r)),r}getContext(e){return this.contexts.get(e)||null}static \u0275fac=function(r){return new(r||t)(P(Re))};static \u0275prov=re({token:t,factory:t.\u0275fac,providedIn:"root"})}return t})(),zu=class{_root;constructor(n){this._root=n}get root(){return this._root.value}parent(n){let e=this.pathFromRoot(n);return e.length>1?e[e.length-2]:null}children(n){let e=eb(n,this._root);return e?e.children.map(r=>r.value):[]}firstChild(n){let e=eb(n,this._root);return e&&e.children.length>0?e.children[0].value:null}siblings(n){let e=tb(n,this._root);return e.length<2?[]:e[e.length-2].children.map(i=>i.value).filter(i=>i!==n)}pathFromRoot(n){return tb(n,this._root).map(e=>e.value)}};function eb(t,n){if(t===n.value)return n;for(let e of n.children){let r=eb(t,e);if(r)return r}return null}function tb(t,n){if(t===n.value)return[n];for(let e of n.children){let r=tb(t,e);if(r.length)return r.unshift(n),r}return[]}var Ut=class{value;children;constructor(n,e){this.value=n,this.children=e}toString(){return`TreeNode(${this.value})`}};function fa(t){let n={};return t&&t.children.forEach(e=>n[e.value.outlet]=e),n}var gl=class extends zu{snapshot;constructor(n,e){super(n),this.snapshot=e,mb(this,n)}toString(){return this.snapshot.toString()}};function Lw(t,n){let e=HO(t,n),r=new rt([new si("",{})]),i=new rt({}),o=new rt({}),a=new rt({}),s=new rt(""),l=new Pr(r,i,a,s,o,ae,t,e.root);return l.snapshot=e.root,new gl(new Ut(l,[]),e)}function HO(t,n){let e={},r={},i={},a=new ga([],e,i,"",r,ae,t,null,{},n);return new bl("",new Ut(a,[]))}var Pr=class{urlSubject;paramsSubject;queryParamsSubject;fragmentSubject;dataSubject;outlet;component;snapshot;_futureSnapshot;_routerState;_paramMap;_queryParamMap;title;url;params;queryParams;fragment;data;resources;_localInjector;pending;paramsSignal;queryParamsSignal;paramMapSignal;queryParamMapSignal;fragmentSignal;dataSignal;constructor(n,e,r,i,o,a,s,l){this.urlSubject=n,this.paramsSubject=e,this.queryParamsSubject=r,this.fragmentSubject=i,this.dataSubject=o,this.outlet=a,this.component=s,this._futureSnapshot=l,this.title=this.dataSubject?.pipe(ce(c=>c[wl]))??G(void 0),this.url=n,this.params=e,this.queryParams=r,this.fragment=i,this.data=o}get routeConfig(){return this._futureSnapshot.routeConfig}get root(){return this._routerState.root}get parent(){return this._routerState.parent(this)}get firstChild(){return this._routerState.firstChild(this)}get children(){return this._routerState.children(this)}get pathFromRoot(){return this._routerState.pathFromRoot(this)}get paramMap(){return this._paramMap??=this.params.pipe(ce(n=>ao(n))),this._paramMap}get queryParamMap(){return this._queryParamMap??=this.queryParams.pipe(ce(n=>ao(n))),this._queryParamMap}toString(){return this.snapshot?this.snapshot.toString():`Future(${this._futureSnapshot})`}_setPending(n){this._futureSnapshot=n,this.pending?.set(!0)}},zO="always";function fb(t,n,e){let r,{routeConfig:i}=t;return n!==null&&(e==="always"||i?.path===""||!n.component&&!n.routeConfig?.loadComponent)?r={params:Object.keys(t.params).length===0?n.params:Object.freeze(y(y({},n.params),t.params)),data:Object.freeze(y(y({},n.data),t.data)),resolve:y(y(y(y({},t.data),n.data),i?.data),t._resolvedData)}:r={params:Object.freeze(y({},t.params)),data:Object.freeze(y({},t.data)),resolve:y(y({},t.data),t._resolvedData??{})},i&&jw(i)&&(r.resolve[wl]=i.title),r}var ga=class{url;params;queryParams;fragment;data;outlet;component;routeConfig;_resolve;_resolvedData;_routerState;_paramMap;_queryParamMap;_environmentInjector;resources;get title(){return this.data?.[wl]}constructor(n,e,r,i,o,a,s,l,c,d){this.url=n,this.params=e,this.queryParams=r,this.fragment=i,this.data=o,this.outlet=a,this.component=s,this.routeConfig=l,this._resolve=c,this._environmentInjector=d}get root(){return this._routerState.root}get parent(){return this._routerState.parent(this)}get firstChild(){return this._routerState.firstChild(this)}get children(){return this._routerState.children(this)}get pathFromRoot(){return this._routerState.pathFromRoot(this)}get paramMap(){return this._paramMap??=ao(this.params),this._paramMap}get queryParamMap(){return this._queryParamMap??=ao(this.queryParams),this._queryParamMap}toString(){let n=this.url.map(r=>r.toString()).join("/"),e=this.routeConfig?this.routeConfig.path:"";return`Route(url:'${n}', path:'${e}')`}},bl=class extends zu{url;constructor(n,e){super(e),this.url=n,mb(this,e)}toString(){return Vw(this._root)}};function mb(t,n){n.value._routerState=t,n.children.forEach(e=>mb(t,e))}function Vw(t){let n=t.children.length>0?` { ${t.children.map(Vw).join(", ")} } `:"";return`${t.value}${n}`}function Yg(t){if(t.snapshot){let n=t.snapshot,e=t._futureSnapshot;t.snapshot=e,rr(n.queryParams,e.queryParams)||t.queryParamsSubject.next(e.queryParams),n.fragment!==e.fragment&&t.fragmentSubject.next(e.fragment),rr(n.params,e.params)||t.paramsSubject.next(e.params),gO(n.url,e.url)||t.urlSubject.next(e.url),rr(n.data,e.data)||t.dataSubject.next(e.data)}else t.snapshot=t._futureSnapshot,t.dataSubject.next(t._futureSnapshot.data)}function nb(t,n){let e=rr(t.params,n.params)&&xO(t.url,n.url),r=!t.parent!=!n.parent;return e&&!r&&(!t.parent||nb(t.parent,n.parent))}function jw(t){return typeof t.title=="string"||t.title===null}var Bw=new v(""),El=(()=>{class t{activated=null;get activatedComponentRef(){return this.activated}_activatedRoute=null;name=ae;activateEvents=new F;deactivateEvents=new F;attachEvents=new F;detachEvents=new F;routerOutletData=no();parentContexts=f(so);location=f(Ot);changeDetector=f(Ve);inputBinder=f(nf,{optional:!0});supportsBindingToComponentInputs=!0;ngOnChanges(e){if(e.name){let{firstChange:r,previousValue:i}=e.name;if(r)return;this.isTrackedInParentContexts(i)&&(this.deactivate(),this.parentContexts.onChildOutletDestroyed(i)),this.initializeOutletWithName()}}ngOnDestroy(){this.isTrackedInParentContexts(this.name)&&this.parentContexts.onChildOutletDestroyed(this.name),this.inputBinder?.unsubscribeFromRouteData(this)}isTrackedInParentContexts(e){return this.parentContexts.getContext(e)?.outlet===this}ngOnInit(){this.initializeOutletWithName()}initializeOutletWithName(){if(this.parentContexts.onChildOutletCreated(this.name,this),this.activated)return;let e=this.parentContexts.getContext(this.name);e?.route&&(e.attachRef?this.attach(e.attachRef,e.route):this.activateWith(e.route,e.injector))}get isActivated(){return!!this.activated}get component(){if(!this.activated)throw new S(4012,!1);return this.activated.instance}get activatedRoute(){if(!this.activated)throw new S(4012,!1);return this._activatedRoute}get activatedRouteData(){return this._activatedRoute?this._activatedRoute.snapshot.data:{}}detach(){if(!this.activated)throw new S(4012,!1);this.location.detach();let e=this.activated;return this.activated=null,this._activatedRoute=null,this.detachEvents.emit(e.instance),e}attach(e,r){this.activated=e,this._activatedRoute=r,this.location.insert(e.hostView),this.inputBinder?.bindActivatedRouteToOutletComponent(this,this.location.injector),this.attachEvents.emit(e.instance)}deactivate(){if(this.activated){let e=this.component;this.inputBinder?.unsubscribeFromRouteData(this),this.activated.destroy(),this.activated=null,this._activatedRoute=null,this.deactivateEvents.emit(e)}}activateWith(e,r){if(this.isActivated)throw new S(4013,!1);this._activatedRoute=e;let i=this.location,a=e.snapshot.component,s=this.parentContexts.getOrCreateContext(this.name).children,l=new rb(e,s,i.injector,this.routerOutletData);this.activated=i.createComponent(a,{index:i.length,injector:l,environmentInjector:r}),this.changeDetector.markForCheck(),this.inputBinder?.bindActivatedRouteToOutletComponent(this,this.location.injector),this.activateEvents.emit(this.activated.instance)}static \u0275fac=function(r){return new(r||t)};static \u0275dir=I({type:t,selectors:[["router-outlet"]],inputs:{name:"name",routerOutletData:[1,"routerOutletData"]},outputs:{activateEvents:"activate",deactivateEvents:"deactivate",attachEvents:"attach",detachEvents:"detach"},exportAs:["outlet"],features:[Le]})}return t})(),rb=class{route;childContexts;parent;outletData;constructor(n,e,r,i){this.route=n,this.childContexts=e,this.parent=r,this.outletData=i}get(n,e){return n===Pr?this.route:n===so?this.childContexts:n===Bw?this.outletData:this.parent.get(n,e)}},nf=new v("");var pb=(()=>{class t{static \u0275fac=function(r){return new(r||t)};static \u0275cmp=k({type:t,selectors:[["ng-component"]],exportAs:["emptyRouterOutlet"],decls:1,vars:0,template:function(r,i){r&1&&ye(0,"router-outlet")},dependencies:[El],encapsulation:2,changeDetection:1})}return t})();function hb(t){let n=t.children&&t.children.map(hb),e=n?X(y({},t),{children:n}):y({},t);return!e.component&&!e.loadComponent&&(n||e.loadChildren)&&e.outlet&&e.outlet!==ae&&(e.component=pb),e}var fl="imperative",vt=(function(t){return t[t.NavigationStart=0]="NavigationStart",t[t.NavigationEnd=1]="NavigationEnd",t[t.NavigationCancel=2]="NavigationCancel",t[t.NavigationError=3]="NavigationError",t[t.RoutesRecognized=4]="RoutesRecognized",t[t.ResolveStart=5]="ResolveStart",t[t.ResolveEnd=6]="ResolveEnd",t[t.GuardsCheckStart=7]="GuardsCheckStart",t[t.GuardsCheckEnd=8]="GuardsCheckEnd",t[t.RouteConfigLoadStart=9]="RouteConfigLoadStart",t[t.RouteConfigLoadEnd=10]="RouteConfigLoadEnd",t[t.ChildActivationStart=11]="ChildActivationStart",t[t.ChildActivationEnd=12]="ChildActivationEnd",t[t.ActivationStart=13]="ActivationStart",t[t.ActivationEnd=14]="ActivationEnd",t[t.Scroll=15]="Scroll",t[t.NavigationSkipped=16]="NavigationSkipped",t})(vt||{}),mn=class{id;url;constructor(n,e){this.id=n,this.url=e}},lo=class extends mn{type=vt.NavigationStart;navigationTrigger;restoredState;constructor(n,e,r="imperative",i=null){super(n,e),this.navigationTrigger=r,this.restoredState=i}toString(){return`NavigationStart(id: ${this.id}, url: '${this.url}')`}},Bn=class extends mn{urlAfterRedirects;type=vt.NavigationEnd;constructor(n,e,r){super(n,e),this.urlAfterRedirects=r}toString(){return`NavigationEnd(id: ${this.id}, url: '${this.url}', urlAfterRedirects: '${this.urlAfterRedirects}')`}},It=(function(t){return t[t.Redirect=0]="Redirect",t[t.SupersededByNewNavigation=1]="SupersededByNewNavigation",t[t.NoDataFromResolver=2]="NoDataFromResolver",t[t.GuardRejected=3]="GuardRejected",t[t.Aborted=4]="Aborted",t})(It||{}),vl=(function(t){return t[t.IgnoredSameUrlNavigation=0]="IgnoredSameUrlNavigation",t[t.IgnoredByUrlHandlingStrategy=1]="IgnoredByUrlHandlingStrategy",t})(vl||{}),In=class extends mn{reason;code;type=vt.NavigationCancel;constructor(n,e,r,i){super(n,e),this.reason=r,this.code=i}toString(){return`NavigationCancel(id: ${this.id}, url: '${this.url}')`}};function Uw(t){return t instanceof In&&(t.code===It.Redirect||t.code===It.SupersededByNewNavigation)}var Lr=class extends mn{reason;code;type=vt.NavigationSkipped;constructor(n,e,r,i){super(n,e),this.reason=r,this.code=i}},co=class extends mn{error;target;type=vt.NavigationError;constructor(n,e,r,i){super(n,e),this.error=r,this.target=i}toString(){return`NavigationError(id: ${this.id}, url: '${this.url}', error: ${this.error})`}},yl=class extends mn{urlAfterRedirects;state;type=vt.RoutesRecognized;constructor(n,e,r,i){super(n,e),this.urlAfterRedirects=r,this.state=i}toString(){return`RoutesRecognized(id: ${this.id}, url: '${this.url}', urlAfterRedirects: '${this.urlAfterRedirects}', state: ${this.state})`}},$u=class extends mn{urlAfterRedirects;state;type=vt.GuardsCheckStart;constructor(n,e,r,i){super(n,e),this.urlAfterRedirects=r,this.state=i}toString(){return`GuardsCheckStart(id: ${this.id}, url: '${this.url}', urlAfterRedirects: '${this.urlAfterRedirects}', state: ${this.state})`}},Wu=class extends mn{urlAfterRedirects;state;shouldActivate;type=vt.GuardsCheckEnd;constructor(n,e,r,i,o){super(n,e),this.urlAfterRedirects=r,this.state=i,this.shouldActivate=o}toString(){return`GuardsCheckEnd(id: ${this.id}, url: '${this.url}', urlAfterRedirects: '${this.urlAfterRedirects}', state: ${this.state}, shouldActivate: ${this.shouldActivate})`}},Gu=class extends mn{urlAfterRedirects;state;type=vt.ResolveStart;constructor(n,e,r,i){super(n,e),this.urlAfterRedirects=r,this.state=i}toString(){return`ResolveStart(id: ${this.id}, url: '${this.url}', urlAfterRedirects: '${this.urlAfterRedirects}', state: ${this.state})`}},qu=class extends mn{urlAfterRedirects;state;type=vt.ResolveEnd;constructor(n,e,r,i){super(n,e),this.urlAfterRedirects=r,this.state=i}toString(){return`ResolveEnd(id: ${this.id}, url: '${this.url}', urlAfterRedirects: '${this.urlAfterRedirects}', state: ${this.state})`}},Yu=class{route;type=vt.RouteConfigLoadStart;constructor(n){this.route=n}toString(){return`RouteConfigLoadStart(path: ${this.route.path})`}},Ku=class{route;type=vt.RouteConfigLoadEnd;constructor(n){this.route=n}toString(){return`RouteConfigLoadEnd(path: ${this.route.path})`}},Zu=class{snapshot;type=vt.ChildActivationStart;constructor(n){this.snapshot=n}toString(){return`ChildActivationStart(path: '${this.snapshot.routeConfig&&this.snapshot.routeConfig.path||""}')`}},Xu=class{snapshot;type=vt.ChildActivationEnd;constructor(n){this.snapshot=n}toString(){return`ChildActivationEnd(path: '${this.snapshot.routeConfig&&this.snapshot.routeConfig.path||""}')`}},Qu=class{snapshot;type=vt.ActivationStart;constructor(n){this.snapshot=n}toString(){return`ActivationStart(path: '${this.snapshot.routeConfig&&this.snapshot.routeConfig.path||""}')`}},Ju=class{snapshot;type=vt.ActivationEnd;constructor(n){this.snapshot=n}toString(){return`ActivationEnd(path: '${this.snapshot.routeConfig&&this.snapshot.routeConfig.path||""}')`}};var ba=class{},_l=class{},va=class{url;navigationBehaviorOptions;constructor(n,e){this.url=n,this.navigationBehaviorOptions=e}};function $O(t){return!(t instanceof ba)&&!(t instanceof va)&&!(t instanceof _l)}function WO(t,n,e){let r=new Set,i=xl(t,n._root,e?e._root:void 0,r);return{newlyCreatedRoutes:r,state:new gl(i,n)}}function xl(t,n,e,r){if(e&&t.shouldReuseRoute(n.value,e.value.snapshot)){let i=e.value;i._setPending(n.value);let o=GO(t,n,e,r);return new Ut(i,o)}else{if(t.shouldAttach(n.value)){let a=t.retrieve(n.value);if(a!==null){let s=a.route;return s.value._setPending(n.value),s.children=n.children.map(l=>xl(t,l,void 0,r)),s}}let i=qO(n.value);i._setPending(n.value),r.add(i);let o=n.children.map(a=>xl(t,a,void 0,r));return new Ut(i,o)}}function GO(t,n,e,r){return n.children.map(i=>{for(let o of e.children)if(t.shouldReuseRoute(i.value,o.value.snapshot))return xl(t,i,o,r);return xl(t,i,void 0,r)})}function qO(t){return new Pr(new rt(t.url),new rt(t.params),new rt(t.queryParams),new rt(t.fragment),new rt(t.data),t.outlet,t.component,t)}var di=class t extends Error{redirectTo;navigationBehaviorOptions;constructor(n,e){super(),this.redirectTo=n,this.navigationBehaviorOptions=e,Object.setPrototypeOf(this,t.prototype)}},Hw="ngNavigationCancelingError";function ml(t,n){let{redirectTo:e,navigationBehaviorOptions:r}=ci(n)?{redirectTo:n,navigationBehaviorOptions:void 0}:n,i=zw(!1,It.Redirect);return i.url=e,i.navigationBehaviorOptions=r,i}function zw(t,n){let e=new Error(`NavigationCancelingError: ${t||""}`);return e[Hw]=!0,e.cancellationCode=n,e}function YO(t){return $w(t)&&ci(t.url)}function $w(t){return!!t&&t[Hw]}var ib=class{routeReuseStrategy;futureState;currState;forwardEvent;inputBindingEnabled;constructor(n,e,r,i,o){this.routeReuseStrategy=n,this.futureState=e,this.currState=r,this.forwardEvent=i,this.inputBindingEnabled=o}activate(n){let e=this.futureState._root,r=this.currState?this.currState._root:null;this.deactivateChildRoutes(e,r,n),Yg(this.futureState.root),this.activateChildRoutes(e,r,n)}deactivateChildRoutes(n,e,r){let i=fa(e);n.children.forEach(o=>{let a=o.value.outlet;this.deactivateRoutes(o,i[a],r),delete i[a]}),Object.values(i).forEach(o=>{this.deactivateRouteAndItsChildren(o,r)})}deactivateRoutes(n,e,r){let i=n.value,o=e?e.value:null;if(i===o)if(i.component){let a=r.getContext(i.outlet);a&&this.deactivateChildRoutes(n,e,a.children)}else this.deactivateChildRoutes(n,e,r);else o&&this.deactivateRouteAndItsChildren(e,r)}deactivateRouteAndItsChildren(n,e){n.value.component&&this.routeReuseStrategy.shouldDetach(n.value.snapshot)?this.detachAndStoreRouteSubtree(n,e):this.deactivateRouteAndOutlet(n,e)}detachAndStoreRouteSubtree(n,e){let r=e.getContext(n.value.outlet),i=r&&n.value.component?r.children:e,o=fa(n);for(let a of Object.values(o))this.deactivateRouteAndItsChildren(a,i);if(r&&r.outlet){let a=r.outlet.detach(),s=r.children.contexts;r.resetChildren(),this.routeReuseStrategy.store(n.value.snapshot,{componentRef:a,route:n,contexts:s})}}deactivateRouteAndOutlet(n,e){let r=e.getContext(n.value.outlet),i=r&&n.value.component?r.children:e,o=fa(n);for(let a of Object.values(o))this.deactivateRouteAndItsChildren(a,i);r&&(r.outlet&&(r.outlet.deactivate(),r.children.onOutletDeactivated()),r.attachRef=null,r.route=null),n.value._localInjector?.destroy()}activateChildRoutes(n,e,r){let i=fa(e);n.children.forEach(o=>{this.activateRoutes(o,i[o.value.outlet],r),this.forwardEvent(new Ju(o.value.snapshot))}),n.children.length&&this.forwardEvent(new Xu(n.value.snapshot))}activateRoutes(n,e,r){let i=n.value,o=e?e.value:null;if(Yg(i),i===o)if(i.component){let a=r.getOrCreateContext(i.outlet);this.activateChildRoutes(n,e,a.children)}else this.activateChildRoutes(n,e,r);else if(i.component){let a=r.getOrCreateContext(i.outlet);if(this.routeReuseStrategy.shouldAttach(i.snapshot)){let s=this.routeReuseStrategy.retrieve(i.snapshot);this.routeReuseStrategy.store(i.snapshot,null),a.children.onOutletReAttached(s.contexts),a.attachRef=s.componentRef,a.route=s.route.value,a.outlet&&a.outlet.attach(s.componentRef,s.route.value),Yg(s.route.value),this.activateChildRoutes(n,null,a.children)}else a.attachRef=null,a.route=i,a.outlet&&a.outlet.activateWith(i,a.injector),this.activateChildRoutes(n,null,a.children)}else this.activateChildRoutes(n,null,r)}},ef=class{path;route;constructor(n){this.path=n,this.route=this.path[this.path.length-1]}},pa=class{component;route;constructor(n,e){this.component=n,this.route=e}};function KO(t,n,e){let r=t._root,i=n?n._root:null;return dl(r,i,e,[r.value])}function ZO(t){let n=t.routeConfig?t.routeConfig.canActivateChild:null;return!n||n.length===0?null:{node:t,guards:n}}function xa(t,n){let e=Symbol(),r=n.get(t,e);return r===e?typeof t=="function"&&!Gm(t)?t:n.get(t):r}function dl(t,n,e,r,i={canDeactivateChecks:[],canActivateChecks:[]}){let o=fa(n);return t.children.forEach(a=>{XO(a,o[a.value.outlet],e,r.concat([a.value]),i),delete o[a.value.outlet]}),Object.entries(o).forEach(([a,s])=>pl(s,e.getContext(a),e,i)),i}function XO(t,n,e,r,i={canDeactivateChecks:[],canActivateChecks:[]}){let o=t.value,a=n?n.value:null,s=e?e.getContext(t.value.outlet):null;if(a&&o.routeConfig===a.routeConfig){let l=QO(a,o,o.routeConfig.runGuardsAndResolvers);l?i.canActivateChecks.push(new ef(r)):(o.data=a.data,o._resolvedData=a._resolvedData),o.component?dl(t,n,s?s.children:null,r,i):dl(t,n,e,r,i),l&&s&&s.outlet&&s.outlet.isActivated&&i.canDeactivateChecks.push(new pa(s.outlet.component,a))}else a&&pl(n,s,e,i),i.canActivateChecks.push(new ef(r)),o.component?dl(t,null,s?s.children:null,r,i):dl(t,null,e,r,i);return i}function QO(t,n,e){if(typeof e=="function")return ut(n._environmentInjector,()=>e(t,n));switch(e){case"pathParamsChange":return!oo(t.url,n.url);case"pathParamsOrQueryParamsChange":return!oo(t.url,n.url)||!rr(t.queryParams,n.queryParams);case"always":return!0;case"paramsOrQueryParamsChange":return!nb(t,n)||!rr(t.queryParams,n.queryParams);default:return!nb(t,n)}}function pl(t,n,e,r){let i=fa(t),o=t.value;Object.entries(i).forEach(([a,s])=>{o.component?n?pl(s,n.children.getContext(a),n.children,r):pl(s,null,null,r):pl(s,e?e.getContext(a):null,e,r)}),o.component?n&&n.outlet&&n.outlet.isActivated?r.canDeactivateChecks.push(new pa(n.outlet.component,o)):r.canDeactivateChecks.push(new pa(null,o)):r.canDeactivateChecks.push(new pa(null,o))}function Dl(t){return typeof t=="function"}function JO(t){return typeof t=="boolean"}function e1(t){return t&&Dl(t.canLoad)}function t1(t){return t&&Dl(t.canActivate)}function n1(t){return t&&Dl(t.canActivateChild)}function r1(t){return t&&Dl(t.canDeactivate)}function i1(t){return t&&Dl(t.canMatch)}function Ww(t){return t instanceof ki||t?.name==="EmptyError"}var Ru=Symbol("INITIAL_VALUE");function ya(){return xt(t=>Sm(t.map(n=>n.pipe(Wt(1),mr(e=>{if(e instanceof di)return G(e);throw e}),gn(Ru)))).pipe(ce(n=>{for(let e of n)if(e!==!0){if(e===Ru)return Ru;if(e===!1||o1(e))return e}return!0}),we(n=>n!==Ru),Wt(1)))}function o1(t){return ci(t)||t instanceof di}function Gw(t){return new ne(n=>{if(t.aborted){n.next(),n.complete();return}let e=()=>{n.next(),n.complete()};return t.addEventListener("abort",e),()=>t.removeEventListener("abort",e)})}function qw(t){return pt(Gw(t))}function a1(t){return kt(n=>{let{targetSnapshot:e,currentSnapshot:r,guards:{canActivateChecks:i,canDeactivateChecks:o}}=n;return o.length===0&&i.length===0?G(X(y({},n),{guardsResult:!0})):s1(o,e,r).pipe(kt(a=>a&&JO(a)?l1(e,i,t):G(a)),ce(a=>X(y({},n),{guardsResult:a})))})}function s1(t,n,e){return He(t).pipe(kt(r=>m1(r.component,r.route,e,n)),pr(r=>r!==!0,!0))}function l1(t,n,e){return He(n).pipe(Ti(r=>Fo(d1(r.route.parent,e),c1(r.route,e),f1(t,r.path),u1(t,r.route))),pr(r=>r!==!0,!0))}function c1(t,n){return t!==null&&n&&n(new Qu(t)),G(!0)}function d1(t,n){return t!==null&&n&&n(new Zu(t)),G(!0)}function u1(t,n){let e=n.routeConfig?n.routeConfig.canActivate:null;if(!e||e.length===0)return G(!0);let r=e.map(i=>Ni(()=>{let o=n._environmentInjector,a=xa(i,o),s=t1(a)?a.canActivate(n,t):ut(o,()=>a(n,t));return Sl(s).pipe(pr())}));return G(r).pipe(ya())}function f1(t,n){let e=n[n.length-1],i=n.slice(0,n.length-1).reverse().map(o=>ZO(o)).filter(o=>o!==null).map(o=>Ni(()=>{let a=o.guards.map(s=>{let l=o.node._environmentInjector,c=xa(s,l),d=n1(c)?c.canActivateChild(e,t):ut(l,()=>c(e,t));return Sl(d).pipe(pr())});return G(a).pipe(ya())}));return G(i).pipe(ya())}function m1(t,n,e,r){let i=n&&n.routeConfig?n.routeConfig.canDeactivate:null;if(!i||i.length===0)return G(!0);let o=i.map(a=>{let s=n._environmentInjector,l=xa(a,s);return gb(()=>r1(l)?l.canDeactivate(t,n,e,r):ut(s,()=>l(t,n,e,r))).pipe(pr())});return G(o).pipe(ya())}function p1(t,n,e,r,i){let o=n.canLoad;if(o===void 0||o.length===0)return G(!0);let a=o.map(s=>{let l=xa(s,t),c=gb(()=>e1(l)?l.canLoad(n,e):ut(t,()=>l(n,e)));return i?c.pipe(qw(i)):c});return G(a).pipe(ya(),Yw(r))}function gb(t){try{return Sl(t())}catch(n){return new ne(e=>e.error(n))}}function Yw(t){return pc(ht(n=>{if(typeof n!="boolean")throw ml(t,n)}),ce(n=>n===!0))}function h1(t,n,e,r,i,o){let a=n.canMatch;if(!a||a.length===0)return G(!0);let s=a.map(l=>{let c=xa(l,t);return gb(()=>i1(c)?c.canMatch(n,e,i):ut(t,()=>c(n,e,i))).pipe(qw(o))});return G(s).pipe(ya(),Yw(r))}var nr=class t extends Error{name="NoMatch";segmentGroup;constructor(n){super(),this.segmentGroup=n||null,Object.setPrototypeOf(this,t.prototype)}},Cl=class t extends Error{urlTree;name="AbsoluteRedirect";constructor(n){super(),this.urlTree=n,Object.setPrototypeOf(this,t.prototype)}};function g1(t){throw new S(4e3,!1)}function b1(t){throw zw(!1,It.GuardRejected)}var ob=class{urlSerializer;urlTree;constructor(n,e){this.urlSerializer=n,this.urlTree=e}async lineralizeSegments(n,e){let r=[],i=e.root;for(;;){if(r=r.concat(i.segments),i.numberOfChildren===0)return r;if(i.numberOfChildren>1||!i.children[ae])throw g1(`${n.redirectTo}`);i=i.children[ae]}}async applyRedirectCommands(n,e,r,i,o){let a=await v1(e,i,o);if(a instanceof Ht)throw new Cl(a);let s=this.applyRedirectCreateUrlTree(a,this.urlSerializer.parse(a),n,r);if(a[0]==="/")throw new Cl(s);return s}applyRedirectCreateUrlTree(n,e,r,i){let o=this.createSegmentGroup(n,e.root,r,i);return new Ht(o,this.createQueryParams(e.queryParams,this.urlTree.queryParams),e.fragment)}createQueryParams(n,e){let r={};return Object.entries(n).forEach(([i,o])=>{if(typeof o=="string"&&o[0]===":"){let s=o.substring(1);r[i]=e[s]}else r[i]=o}),r}createSegmentGroup(n,e,r,i){let o=this.createSegments(n,e.segments,r,i),a=Object.create(null);return Object.entries(e.children).forEach(([s,l])=>{a[s]=this.createSegmentGroup(n,l,r,i)}),new Ie(o,a)}createSegments(n,e,r,i){return e.map(o=>o.path[0]===":"?this.findPosParam(n,o,i):this.findOrReturn(o,r))}findPosParam(n,e,r){let i=r[e.path.substring(1)];if(!i)throw new S(4001,!1);return i}findOrReturn(n,e){let r=0;for(let i of e){if(i.path===n.path)return e.splice(r),i;r++}return n}};function v1(t,n,e){if(typeof t=="string")return Promise.resolve(t);let r=t;return Lu(Sl(ut(e,()=>r(n))))}function y1(t,n){return t.providers&&!t._injector&&(t._injector=Hs(t.providers,n,`Route: ${t.path}`)),t._injector??n}function ir(t){return t.outlet||ae}function _1(t,n){let e=t.filter(r=>ir(r)===n);return e.push(...t.filter(r=>ir(r)!==n)),e}var ab={matched:!1,consumedSegments:[],remainingSegments:[],parameters:{},positionalParamSegments:{}};function Kw(t){return{routeConfig:t.routeConfig,url:t.url,params:t.params,queryParams:t.queryParams,fragment:t.fragment,data:t.data,outlet:t.outlet,title:t.title,paramMap:t.paramMap,queryParamMap:t.queryParamMap}}function x1(t,n,e,r,i,o,a){let s=Zw(t,n,e);if(!s.matched)return G(s);let l=Kw(o(s));return r=y1(n,r),h1(r,n,e,i,l,a).pipe(ce(c=>c===!0?s:y({},ab)))}function Zw(t,n,e){if(n.path==="")return n.pathMatch==="full"&&(t.hasChildren()||e.length>0)?y({},ab):{matched:!0,consumedSegments:[],remainingSegments:e,parameters:{},positionalParamSegments:{}};let i=(n.matcher||_w)(e,t,n);if(!i)return y({},ab);let o={};Object.entries(i.posParams??{}).forEach(([s,l])=>{o[s]=l.path});let a=i.consumed.length>0?y(y({},o),i.consumed[i.consumed.length-1].parameters):o;return{matched:!0,consumedSegments:i.consumed,remainingSegments:e.slice(i.consumed.length),parameters:a,positionalParamSegments:i.posParams??{}}}function vw(t,n,e,r){return e.length>0&&S1(t,e,r)?{segmentGroup:new Ie(n,w1(r,new Ie(e,t.children))),slicedSegments:[]}:e.length===0&&E1(t,e,r)?{segmentGroup:new Ie(t.segments,C1(t,e,r,t.children)),slicedSegments:e}:{segmentGroup:new Ie(t.segments,t.children),slicedSegments:e}}function C1(t,n,e,r){let i={};for(let o of e)if(rf(t,n,o)&&!r[ir(o)]){let a=new Ie([],{});i[ir(o)]=a}return y(y({},r),i)}function w1(t,n){let e={};e[ae]=n;for(let r of t)if(r.path===""&&ir(r)!==ae){let i=new Ie([],{});e[ir(r)]=i}return e}function S1(t,n,e){return e.some(r=>rf(t,n,r)&&ir(r)!==ae)}function E1(t,n,e){return e.some(r=>rf(t,n,r))}function rf(t,n,e){return(t.hasChildren()||n.length>0)&&e.pathMatch==="full"?!1:e.path===""}function D1(t,n,e){return n.length===0&&!t.hasChildren()}var sb=class{};async function I1(t,n,e,r,i,o,a,s){return new lb(t,n,e,r,i,a,o,s).recognize()}var M1=31,lb=class{injector;configLoader;rootComponentType;config;urlTree;paramsInheritanceStrategy;urlSerializer;abortSignal;applyRedirects;absoluteRedirectCount=0;allowRedirects=!0;queryParams;constructor(n,e,r,i,o,a,s,l){this.injector=n,this.configLoader=e,this.rootComponentType=r,this.config=i,this.urlTree=o,this.paramsInheritanceStrategy=a,this.urlSerializer=s,this.abortSignal=l,this.applyRedirects=new ob(this.urlSerializer,this.urlTree),this.queryParams=Object.freeze(y({},this.urlTree.queryParams))}noMatchError(n){return new S(4002,`'${n.segmentGroup}'`)}async recognize(){let n=vw(this.urlTree.root,[],[],this.config).segmentGroup,{children:e,rootSnapshot:r}=await this.match(n),i=new Ut(r,e),o=new bl("",i),a=Aw(r,[],this.urlTree.queryParams,this.urlTree.fragment);return a.queryParams=this.urlTree.queryParams,o.url=this.urlSerializer.serialize(a),{state:o,tree:a}}async match(n){let e=new ga([],Object.freeze({}),this.queryParams,this.urlTree.fragment,Object.freeze({}),ae,this.rootComponentType,null,{},this.injector);try{return{children:await this.processSegmentGroup(this.injector,this.config,n,ae,e),rootSnapshot:e}}catch(r){if(r instanceof Cl)return this.absoluteRedirectCount++,this.absoluteRedirectCount>M1&&(this.allowRedirects=!1),this.urlTree=r.urlTree,this.queryParams=Object.freeze(y({},this.urlTree.queryParams)),this.match(r.urlTree.root);throw r instanceof nr?this.noMatchError(r):r}}async processSegmentGroup(n,e,r,i,o){if(r.segments.length===0&&r.hasChildren())return this.processChildren(n,e,r,o);let a=await this.processSegment(n,e,r,r.segments,i,!0,o);return a instanceof Ut?[a]:[]}async processChildren(n,e,r,i){let o=[];for(let l of Object.keys(r.children))l==="primary"?o.unshift(l):o.push(l);let a=[];for(let l of o){let c=r.children[l],d=_1(e,l),u=await this.processSegment(n,d,c,c.segments,l,!0,i);u instanceof Ut&&a.push(u)}let s=Xw(a);return k1(s),s}async processSegment(n,e,r,i,o,a,s){for(let l of e)try{return await this.processSegmentAgainstRoute(l._injector??n,e,l,r,i,o,a,s)}catch(c){if(c instanceof nr||Ww(c))continue;throw c}if(D1(r,i))return new sb;throw new nr(r)}async processSegmentAgainstRoute(n,e,r,i,o,a,s,l){if(ir(r)!==a&&(a===ae||!rf(i,o,r)||!r.children?.length&&!r.loadChildren||o.length===0&&!i.hasChildren()))throw new nr(i);if(r.redirectTo===void 0)return this.matchSegmentAgainstRoute(n,i,r,o,a,l);if(this.allowRedirects&&s)return this.expandSegmentAgainstRouteUsingRedirect(n,i,e,r,o,a,l);throw new nr(i)}async expandSegmentAgainstRouteUsingRedirect(n,e,r,i,o,a,s){let{matched:l,parameters:c,consumedSegments:d,positionalParamSegments:u,remainingSegments:p}=Zw(e,i,o);if(!l)throw new nr(e);let m=this.createSnapshot(n,i,o,c,s);if(this.abortSignal.aborted)throw new Error(this.abortSignal.reason);let g=await this.applyRedirects.applyRedirectCommands(d,i.redirectTo,u,Kw(m),n),C=await this.applyRedirects.lineralizeSegments(i,g);return this.processSegment(n,r,e,C.concat(p),a,!1,s)}createSnapshot(n,e,r,i,o){let a=new ga(r,i,this.queryParams,this.urlTree.fragment,A1(e),ir(e),e.component??e._loadedComponent??null,e,R1(e),n),s=fb(a,o,this.paramsInheritanceStrategy);return a.params=s.params,a.data=s.data,a}async matchSegmentAgainstRoute(n,e,r,i,o,a){if(this.abortSignal.aborted)throw new Error(this.abortSignal.reason);let s=nt=>this.createSnapshot(n,r,nt.consumedSegments,nt.parameters,a),l=await Lu(x1(e,r,i,n,this.urlSerializer,s,this.abortSignal));if(r.path==="**"&&(e.children={}),!l?.matched)throw new nr(e);n=r._injector??n;let{routes:c}=await this.getChildConfig(n,r,i),d=r._loadedInjector??n,{parameters:u,consumedSegments:p,remainingSegments:m}=l,g=this.createSnapshot(n,r,p,u,a),C=ir(r)===o,{segmentGroup:E,slicedSegments:Y}=C?vw(e,p,m,c):{segmentGroup:e,slicedSegments:m};if(C&&Y.length===0&&E.hasChildren()){let nt=await this.processChildren(d,c,E,g);return new Ut(g,nt)}if(C&&c.length===0&&Y.length===0)return new Ut(g,[]);let oe=await this.processSegment(d,c,E,Y,C?ae:o,!0,g);if(!C&&!(oe instanceof Ut))throw new nr(e);return new Ut(g,oe instanceof Ut?[oe]:[])}async getChildConfig(n,e,r){if(e.children)return{routes:e.children,injector:n};if(e.loadChildren){if(e._loadedRoutes!==void 0){let o=e._loadedNgModuleFactory;return o&&!e._loadedInjector&&(e._loadedInjector=o.create(n).injector),{routes:e._loadedRoutes,injector:e._loadedInjector}}if(this.abortSignal.aborted)throw new Error(this.abortSignal.reason);if(await Lu(p1(n,e,r,this.urlSerializer,this.abortSignal))){let o=await this.configLoader.loadChildren(n,e);return e._loadedRoutes=o.routes,e._loadedInjector=o.injector,e._loadedNgModuleFactory=o.factory,o}throw b1(e)}return{routes:[],injector:n}}};function k1(t){t.sort((n,e)=>n.value.outlet===ae?-1:e.value.outlet===ae?1:n.value.outlet.localeCompare(e.value.outlet))}function N1(t){let n=t.value.routeConfig;return n&&n.path===""}function Xw(t){let n=[],e=new Set;for(let i of t){if(!N1(i)){n.push(i);continue}let o=n.find(a=>i.value.routeConfig===a.value.routeConfig);o!==void 0?(o.children.push(...i.children),e.add(o)):n.push(i)}for(let i of e){let o=Xw(i.children);n.push(new Ut(i.value,o))}let r=n.filter(i=>!e.has(i));return T1(r),r}function T1(t){let n=Object.create(null);t.forEach(e=>{let r=n[e.value.outlet];if(r){let i=r.url.map(a=>a.toString()).join("/"),o=e.value.url.map(a=>a.toString()).join("/");throw new S(4006,!1)}n[e.value.outlet]=e.value})}function A1(t){return t.data||{}}function R1(t){return t.resolve||{}}function O1(t,n,e,r,i,o,a){return kt(async s=>{let{state:l,tree:c}=await I1(t,n,e,r,s.extractedUrl,i,o,a);return X(y({},s),{targetSnapshot:l,urlAfterRedirects:c})})}function F1(t){return kt(n=>{let{targetSnapshot:e,guards:{canActivateChecks:r}}=n;if(!r.length)return G(n);let i=new Set(r.map(s=>s.route)),o=new Set;for(let s of i)if(!o.has(s))for(let l of Qw(s))o.add(l);let a=0;return He(o).pipe(Ti(s=>i.has(s)?P1(s,e,t):(s.data=fb(s,s.parent,t).resolve,G(void 0))),ht(()=>a++),jc(1),kt(s=>a===o.size?G(n):Ge))})}function Qw(t){let n=t.children.map(e=>Qw(e)).flat();return[t,...n]}function P1(t,n,e){let r=t.routeConfig,i=t._resolve;return r?.title!==void 0&&!jw(r)&&(i[wl]=r.title),Ni(()=>(t.data=fb(t,t.parent,e).resolve,L1(i,t,n).pipe(ce(o=>(t._resolvedData=o,t.data=y(y({},t.data),o),null)))))}function L1(t,n,e){let r=Zg(t);if(r.length===0)return G({});let i={};return He(r).pipe(kt(o=>V1(t[o],n,e).pipe(pr(),ht(a=>{if(a instanceof di)throw ml(new li,a);i[o]=a}))),jc(1),ce(()=>i),mr(o=>Ww(o)?Ge:Qa(o)))}function V1(t,n,e){let r=n._environmentInjector,i=xa(t,r),o=i.resolve?i.resolve(n,e):ut(r,()=>i(n,e));return Sl(o)}var Jw=new v("");function cb(t){return xt(n=>{let e=t(n);return e?He(e).pipe(ce(()=>n)):G(n)})}var bb=(()=>{class t{buildTitle(e){let r,i=e.root;for(;i!==void 0;)r=this.getResolvedTitleForRoute(i)??r,i=i.children.find(o=>o.outlet===ae);return r}getResolvedTitleForRoute(e){return e.data[wl]}static \u0275fac=function(r){return new(r||t)};static \u0275prov=M({token:t,factory:()=>f(eS)})}return t})(),eS=(()=>{class t extends bb{title;constructor(e){super(),this.title=e}updateTitle(e){let r=this.buildTitle(e);r!==void 0&&this.title.setTitle(r)}static \u0275fac=function(r){return new(r||t)(P(uw))};static \u0275prov=re({token:t,factory:t.\u0275fac,providedIn:"root"})}return t})(),Ca=new v("",{factory:()=>({})}),Il=new v(""),tS=(()=>{class t{componentLoaders=new WeakMap;childrenLoaders=new WeakMap;onLoadStartListener;onLoadEndListener;compiler=f(fg);async loadComponent(e,r){if(this.componentLoaders.get(r))return this.componentLoaders.get(r);if(r._loadedComponent)return Promise.resolve(r._loadedComponent);this.onLoadStartListener&&this.onLoadStartListener(r);let i=(async()=>{try{let o=await Cw(ut(e,()=>r.loadComponent())),a=await rS(bg(o));return this.onLoadEndListener&&this.onLoadEndListener(r),r._loadedComponent=a,a}finally{this.componentLoaders.delete(r)}})();return this.componentLoaders.set(r,i),i}loadChildren(e,r){if(this.childrenLoaders.get(r))return this.childrenLoaders.get(r);if(r._loadedRoutes)return Promise.resolve({routes:r._loadedRoutes,injector:r._loadedInjector});this.onLoadStartListener&&this.onLoadStartListener(r);let i=(async()=>{try{let o=await nS(r,this.compiler,e,this.onLoadEndListener);return r._loadedRoutes=o.routes,r._loadedInjector=o.injector,r._loadedNgModuleFactory=o.factory,o}finally{this.childrenLoaders.delete(r)}})();return this.childrenLoaders.set(r,i),i}static \u0275fac=function(r){return new(r||t)};static \u0275prov=M({token:t,factory:t.\u0275fac})}return t})();async function nS(t,n,e,r){let i=await Cw(ut(e,()=>t.loadChildren())),o=await rS(bg(i)),a;o instanceof tu||Array.isArray(o)?a=o:a=await n.compileModuleAsync(o),r&&r(t);let s,l,c=!1,d;return Array.isArray(a)?(l=a,c=!0):(s=a.create(e).injector,d=a,l=s.get(Il,[],{optional:!0,self:!0}).flat()),{routes:l.map(hb),injector:s,factory:d}}async function rS(t){return t}var of=(()=>{class t{static \u0275fac=function(r){return new(r||t)};static \u0275prov=M({token:t,factory:()=>f(j1)})}return t})(),j1=(()=>{class t{shouldProcessUrl(e){return!0}extract(e){return e}merge(e,r){return e}static \u0275fac=function(r){return new(r||t)};static \u0275prov=M({token:t,factory:t.\u0275fac})}return t})(),iS=new v("");var B1=()=>{},oS=new v(""),aS=(()=>{class t{currentNavigation=Z(null,{equal:()=>!1});currentTransition=null;lastSuccessfulNavigation=Z(null);events=new D;transitionAbortWithErrorSubject=new D;configLoader=f(tS);environmentInjector=f(Re);destroyRef=f(dt);urlSerializer=f(_a);rootContexts=f(so);location=f(ai);inputBindingEnabled=f(nf,{optional:!0})!==null;titleStrategy=f(bb);options=f(Ca,{optional:!0})||{};paramsInheritanceStrategy=this.options.paramsInheritanceStrategy||zO;urlHandlingStrategy=f(of);createViewTransition=f(iS,{optional:!0});navigationErrorHandler=f(oS,{optional:!0});routerResourcesFeature=f(Jw,{optional:!0});navigationId=0;get hasRequestedNavigation(){return this.navigationId!==0}transitions;afterPreactivation=()=>G(void 0);rootComponentType=null;destroyed=!1;constructor(){let e=i=>this.events.next(new Yu(i)),r=i=>this.events.next(new Ku(i));this.configLoader.onLoadEndListener=r,this.configLoader.onLoadStartListener=e,this.destroyRef.onDestroy(()=>{this.destroyed=!0})}complete(){this.transitions?.complete()}handleNavigationRequest(e){let r=++this.navigationId;te(()=>{this.transitions?.next(X(y({},e),{extractedUrl:this.urlHandlingStrategy.extract(e.rawUrl),targetSnapshot:null,targetRouterState:null,guards:{canActivateChecks:[],canDeactivateChecks:[]},guardsResult:null,id:r,routesRecognizeHandler:{},beforeActivateHandler:{}}))})}setupNavigations(e){return this.transitions=new rt(null),this.transitions.pipe(we(r=>r!==null),xt(r=>{let i=!0,o=!1,a=new AbortController,s=()=>!o&&this.currentTransition?.id===r.id;return G(r).pipe(xt(l=>{if(this.navigationId>r.id)return this.cancelNavigationTransition(r,"",It.SupersededByNewNavigation),Ge;this.currentTransition=r;let c=this.lastSuccessfulNavigation();this.currentNavigation.set({id:l.id,initialUrl:l.rawUrl,extractedUrl:l.extractedUrl,targetBrowserUrl:typeof l.extras.browserUrl=="string"?this.urlSerializer.parse(l.extras.browserUrl):l.extras.browserUrl,trigger:l.source,extras:l.extras,previousNavigation:c?X(y({},c),{previousNavigation:null}):null,abort:()=>a.abort(),routesRecognizeHandler:l.routesRecognizeHandler,beforeActivateHandler:l.beforeActivateHandler});let d=!e.navigated||this.isUpdatingInternalState()||this.isUpdatedBrowserUrl(),u=l.extras.onSameUrlNavigation??e.onSameUrlNavigation;if(!d&&u!=="reload")return this.events.next(new Lr(l.id,this.urlSerializer.serialize(l.rawUrl),"",vl.IgnoredSameUrlNavigation)),l.resolve(!1),Ge;if(this.urlHandlingStrategy.shouldProcessUrl(l.rawUrl))return G(l).pipe(xt(p=>(this.events.next(new lo(p.id,this.urlSerializer.serialize(p.extractedUrl),p.source,p.restoredState)),p.id!==this.navigationId?Ge:Promise.resolve(p))),O1(this.environmentInjector,this.configLoader,this.rootComponentType,e.config,this.urlSerializer,this.paramsInheritanceStrategy,a.signal),ht(p=>{r.targetSnapshot=p.targetSnapshot,r.urlAfterRedirects=p.urlAfterRedirects,this.currentNavigation.update(m=>(m.finalUrl=p.urlAfterRedirects,m)),this.events.next(new _l)}),xt(p=>He(r.routesRecognizeHandler.deferredHandle??G(void 0)).pipe(ce(()=>p))),ht(()=>{let p=new yl(l.id,this.urlSerializer.serialize(l.extractedUrl),this.urlSerializer.serialize(l.urlAfterRedirects),l.targetSnapshot);this.events.next(p)}));if(d&&this.urlHandlingStrategy.shouldProcessUrl(l.currentRawUrl)){let{id:p,extractedUrl:m,source:g,restoredState:C,extras:E}=l,Y=new lo(p,this.urlSerializer.serialize(m),g,C);this.events.next(Y);let oe=Lw(this.rootComponentType,this.environmentInjector).snapshot;return this.currentTransition=r=X(y({},l),{targetSnapshot:oe,urlAfterRedirects:m,extras:X(y({},E),{skipLocationChange:!1,replaceUrl:!1})}),this.currentNavigation.update(nt=>(nt.finalUrl=m,nt)),G(r)}else return this.events.next(new Lr(l.id,this.urlSerializer.serialize(l.extractedUrl),"",vl.IgnoredByUrlHandlingStrategy)),l.resolve(!1),Ge}),ce(l=>{let c=new $u(l.id,this.urlSerializer.serialize(l.extractedUrl),this.urlSerializer.serialize(l.urlAfterRedirects),l.targetSnapshot);return this.events.next(c),this.currentTransition=r=X(y({},l),{guards:KO(l.targetSnapshot,l.currentSnapshot,this.rootContexts)}),r}),a1(l=>this.events.next(l)),xt(l=>{if(r.guardsResult=l.guardsResult,l.guardsResult&&typeof l.guardsResult!="boolean")throw ml(this.urlSerializer,l.guardsResult);let c=new Wu(l.id,this.urlSerializer.serialize(l.extractedUrl),this.urlSerializer.serialize(l.urlAfterRedirects),l.targetSnapshot,!!l.guardsResult);if(this.events.next(c),!s())return Ge;if(!l.guardsResult)return this.cancelNavigationTransition(l,"",It.GuardRejected),Ge;if(l.guards.canActivateChecks.length===0)return G(l);let d=new Gu(l.id,this.urlSerializer.serialize(l.extractedUrl),this.urlSerializer.serialize(l.urlAfterRedirects),l.targetSnapshot);if(this.events.next(d),!s())return Ge;let u=!1;return G(l).pipe(F1(this.paramsInheritanceStrategy),ht({next:()=>{u=!0;let p=new qu(l.id,this.urlSerializer.serialize(l.extractedUrl),this.urlSerializer.serialize(l.urlAfterRedirects),l.targetSnapshot);this.events.next(p)},complete:()=>{u||this.cancelNavigationTransition(l,"",It.NoDataFromResolver)}}))}),cb(l=>{let c=u=>{let p=[];if(u.routeConfig?._loadedComponent)u.component=u.routeConfig?._loadedComponent;else if(u.routeConfig?.loadComponent){let m=u._environmentInjector;p.push(this.configLoader.loadComponent(m,u.routeConfig).then(g=>{u.component=g}))}for(let m of u.children)p.push(...c(m));return p},d=c(l.targetSnapshot.root);return d.length===0?G(l):He(Promise.all(d).then(()=>l))}),xt(l=>{let{newlyCreatedRoutes:c,state:d}=WO(e.routeReuseStrategy,l.targetSnapshot,l.currentRouterState);return this.currentTransition=r=l=X(y({},l),{targetRouterState:d,newlyCreatedRoutes:c}),this.currentNavigation.update(u=>(u.targetRouterState=d,u)),G(l)}),this.routerResourcesFeature?.setupAndRunResources(a.signal)??(l=>l),cb(()=>this.afterPreactivation()),xt(()=>{let{currentSnapshot:l,targetSnapshot:c}=r,d=this.createViewTransition?.(this.environmentInjector,l.root,c.root,r.hasUAVisualTransition);return d?He(d).pipe(ce(()=>r)):G(r)}),Wt(1),xt(l=>{i=!1,this.events.next(new ba);let c=r.beforeActivateHandler.deferredHandle;return c?He(c.then(()=>l)):G(l)}),ht(l=>{new ib(e.routeReuseStrategy,r.targetRouterState,r.currentRouterState,c=>this.events.next(c),this.inputBindingEnabled).activate(this.rootContexts),l.newlyCreatedRoutes?.clear(),s()&&(sS(l.targetRouterState),o=!0,this.currentNavigation.update(c=>(c.abort=B1,c)),this.lastSuccessfulNavigation.set(te(this.currentNavigation)),this.events.next(new Bn(l.id,this.urlSerializer.serialize(l.extractedUrl),this.urlSerializer.serialize(l.urlAfterRedirects))),this.titleStrategy?.updateTitle(l.targetRouterState.snapshot),l.resolve(!0))}),pt(Gw(a.signal).pipe(we(()=>!o&&i),ht(()=>{this.cancelNavigationTransition(r,a.signal.reason+"",It.Aborted)}))),ht({complete:()=>{o=!0}}),pt(this.transitionAbortWithErrorSubject.pipe(ht(l=>{throw l}))),Ai(()=>{a.abort(),o||this.cancelNavigationTransition(r,"",It.SupersededByNewNavigation),this.currentTransition?.id===r.id&&(this.currentNavigation.set(null),this.currentTransition=null)}),mr(l=>{if(o=!0,yw(r),this.destroyed)return r.resolve(!1),Ge;if(l instanceof di&&(l=ml(this.urlSerializer,l)),$w(l))this.events.next(new In(r.id,this.urlSerializer.serialize(r.extractedUrl),l.message,l.cancellationCode)),YO(l)?this.events.next(new va(l.url,l.navigationBehaviorOptions)):r.resolve(!1);else{let c=new co(r.id,this.urlSerializer.serialize(r.extractedUrl),l,r.targetSnapshot??void 0);try{let d=ut(this.environmentInjector,()=>this.navigationErrorHandler?.(c));if(d instanceof di){let{message:u,cancellationCode:p}=ml(this.urlSerializer,d);this.events.next(new In(r.id,this.urlSerializer.serialize(r.extractedUrl),u,p)),this.events.next(new va(d.redirectTo,d.navigationBehaviorOptions))}else throw this.events.next(c),l}catch(d){this.options.resolveNavigationPromiseOnError?r.resolve(!1):r.reject(d)}}return Ge}))}))}cancelNavigationTransition(e,r,i){yw(e);let o=new In(e.id,this.urlSerializer.serialize(e.extractedUrl),r,i);this.events.next(o),e.resolve(!1)}isUpdatingInternalState(){return this.currentTransition?.extractedUrl.toString()!==this.currentTransition?.currentUrlTree.toString()}isUpdatedBrowserUrl(){let e=this.urlHandlingStrategy.extract(this.urlSerializer.parse(this.location.path(!0))),r=te(this.currentNavigation),i=r?.targetBrowserUrl??r?.extractedUrl;return e.toString()!==i?.toString()&&!r?.extras.skipLocationChange}static \u0275fac=function(r){return new(r||t)};static \u0275prov=M({token:t,factory:t.\u0275fac})}return t})();function U1(t){return t!==fl}function yw(t){for(let n of t.newlyCreatedRoutes??[])n._localInjector?.destroy(),n._localInjector=void 0;sS(t.targetRouterState)}function sS(t){if(!t)return;let n=e=>{e.value.pending?.set(!1),e.children.forEach(n)};n(t._root)}var lS=new v("");var cS=(()=>{class t{static \u0275fac=function(r){return new(r||t)};static \u0275prov=M({token:t,factory:()=>f(H1)})}return t})(),tf=class{shouldDetach(n){return!1}store(n,e){}shouldAttach(n){return!1}retrieve(n){return null}shouldReuseRoute(n,e){return n.routeConfig===e.routeConfig}shouldDestroyInjector(n){return!0}},H1=(()=>{class t extends tf{static \u0275fac=function(r){return new(r||t)};static \u0275prov=M({token:t,factory:t.\u0275fac})}return t})(),af=(()=>{class t{urlSerializer=f(_a);options=f(Ca,{optional:!0})||{};canceledNavigationResolution=this.options.canceledNavigationResolution||"replace";location=f(ai);urlHandlingStrategy=f(of);urlUpdateStrategy=this.options.urlUpdateStrategy||"deferred";currentUrlTree=new Ht;getCurrentUrlTree(){return this.currentUrlTree}rawUrlTree=this.currentUrlTree;getRawUrlTree(){return this.rawUrlTree}createBrowserPath({finalUrl:e,initialUrl:r,targetBrowserUrl:i}){let o=e!==void 0?this.urlHandlingStrategy.merge(e,r):r,a=i??o;return a instanceof Ht?this.urlSerializer.serialize(a):a}routerUrlState(e){return e?.targetBrowserUrl===void 0||e?.finalUrl===void 0?{}:{\u0275routerUrl:this.urlSerializer.serialize(e.finalUrl)}}commitTransition({targetRouterState:e,finalUrl:r,initialUrl:i}){r&&e?(this.currentUrlTree=r,this.rawUrlTree=this.urlHandlingStrategy.merge(r,i),this.routerState=e):this.rawUrlTree=i}routerState=Lw(null,f(Re));getRouterState(){return this.routerState}_stateMemento=this.createStateMemento();get stateMemento(){return this._stateMemento}updateStateMemento(){this._stateMemento=this.createStateMemento()}createStateMemento(){return{rawUrlTree:this.rawUrlTree,currentUrlTree:this.currentUrlTree,routerState:this.routerState}}restoredState(){return this.location.getState()}static \u0275fac=function(r){return new(r||t)};static \u0275prov=M({token:t,factory:()=>f(z1)})}return t})(),z1=(()=>{class t extends af{currentPageId=0;lastSuccessfulId=-1;get browserPageId(){return this.canceledNavigationResolution!=="computed"?this.currentPageId:this.restoredState()?.\u0275routerPageId??this.currentPageId}registerNonRouterCurrentEntryChangeListener(e){return this.location.subscribe(r=>{r.type==="popstate"&&setTimeout(()=>{e(r.url,r.state,"popstate",{replaceUrl:!0},r.hasUAVisualTransition)})})}handleRouterEvent(e,r){e instanceof lo?this.updateStateMemento():e instanceof Lr?this.commitTransition(r):e instanceof yl?this.urlUpdateStrategy==="eager"&&(r.extras.skipLocationChange||this.setBrowserUrl(this.createBrowserPath(r),r)):e instanceof ba?(this.commitTransition(r),this.urlUpdateStrategy==="deferred"&&!r.extras.skipLocationChange&&this.setBrowserUrl(this.createBrowserPath(r),r)):e instanceof In?Uw(e)?e.code===It.Redirect&&this.routerState===r.targetRouterState&&this.resetInternalState(r):this.restoreHistory(r):e instanceof co?this.restoreHistory(r,!0):e instanceof Bn&&(this.lastSuccessfulId=e.id,this.currentPageId=this.browserPageId)}setBrowserUrl(e,r){let{extras:i,id:o}=r,{replaceUrl:a,state:s}=i;if(this.location.isCurrentPathEqualTo(e)||a){let l=this.browserPageId,c=y(y({},s),this.generateNgRouterState(o,l,r));this.location.replaceState(e,"",c)}else{let l=y(y({},s),this.generateNgRouterState(o,this.browserPageId+1,r));this.location.go(e,"",l)}}restoreHistory(e,r=!1){if(this.canceledNavigationResolution==="computed"){let i=this.browserPageId,o=this.currentPageId-i;o!==0?this.location.historyGo(o):this.getCurrentUrlTree()===e.finalUrl&&o===0&&(this.resetInternalState(e),this.resetUrlToCurrentUrlTree())}else this.canceledNavigationResolution==="replace"&&(r&&this.resetInternalState(e),this.resetUrlToCurrentUrlTree())}resetInternalState({finalUrl:e}){this.routerState=this.stateMemento.routerState,this.currentUrlTree=this.stateMemento.currentUrlTree,this.rawUrlTree=this.urlHandlingStrategy.merge(this.currentUrlTree,e??this.rawUrlTree)}resetUrlToCurrentUrlTree(){this.location.replaceState(this.urlSerializer.serialize(this.getRawUrlTree()),"",this.generateNgRouterState(this.lastSuccessfulId,this.currentPageId))}generateNgRouterState(e,r,i){return this.canceledNavigationResolution==="computed"?y({navigationId:e,\u0275routerPageId:r},this.routerUrlState(i)):y({navigationId:e},this.routerUrlState(i))}static \u0275fac=function(r){return new(r||t)};static \u0275prov=M({token:t,factory:t.\u0275fac})}return t})();function vb(t,n){t.events.pipe(we(e=>e instanceof Bn||e instanceof In||e instanceof co||e instanceof Lr),ce(e=>e instanceof Bn||e instanceof Lr?0:(e instanceof In?e.code===It.Redirect||e.code===It.SupersededByNewNavigation:!1)?2:1),we(e=>e!==2),Wt(1)).subscribe(()=>{n()})}var uo=(()=>{class t{get currentUrlTree(){return this.stateManager.getCurrentUrlTree()}get rawUrlTree(){return this.stateManager.getRawUrlTree()}disposed=!1;nonRouterCurrentEntryChangeSubscription;console=f(ru);stateManager=f(af);options=f(Ca,{optional:!0})||{};pendingTasks=f(wr);urlUpdateStrategy=this.options.urlUpdateStrategy||"deferred";navigationTransitions=f(aS);urlSerializer=f(_a);location=f(ai);urlHandlingStrategy=f(of);injector=f(Re);_events=new D;get events(){return this._events}get routerState(){return this.stateManager.getRouterState()}navigated=!1;routeReuseStrategy=f(cS);injectorCleanup=f(lS,{optional:!0});onSameUrlNavigation=this.options.onSameUrlNavigation||"ignore";config=f(Il,{optional:!0})?.flat()??[];componentInputBindingEnabled=!!f(nf,{optional:!0});currentNavigation=this.navigationTransitions.currentNavigation.asReadonly();constructor(){this.resetConfig(this.config),this.navigationTransitions.setupNavigations(this).subscribe({error:e=>{}}),this.subscribeToNavigationEvents()}eventsSubscription=new be;subscribeToNavigationEvents(){let e=this.navigationTransitions.events.subscribe(r=>{try{let i=this.navigationTransitions.currentTransition,o=te(this.navigationTransitions.currentNavigation);if(i!==null&&o!==null){if(this.stateManager.handleRouterEvent(r,o),r instanceof In&&r.code!==It.Redirect&&r.code!==It.SupersededByNewNavigation)this.navigated=!0;else if(r instanceof Bn)this.navigated=!0,this.injectorCleanup?.(this.routeReuseStrategy,this.routerState,this.config);else if(r instanceof va){let a=r.navigationBehaviorOptions,s=this.urlHandlingStrategy.merge(r.url,i.currentRawUrl),l=y({scroll:i.extras.scroll,browserUrl:i.extras.browserUrl,info:i.extras.info,skipLocationChange:i.extras.skipLocationChange,replaceUrl:i.extras.replaceUrl||this.urlUpdateStrategy==="eager"||U1(i.source)},a);this.scheduleNavigation(s,fl,null,l,i.hasUAVisualTransition,{resolve:i.resolve,reject:i.reject,promise:i.promise})}}$O(r)&&this._events.next(r)}catch(i){this.navigationTransitions.transitionAbortWithErrorSubject.next(i)}});this.eventsSubscription.add(e)}resetRootComponentType(e){this.routerState.root.component=e,this.navigationTransitions.rootComponentType=e}initialNavigation(){this.setUpLocationChangeListener(),this.navigationTransitions.hasRequestedNavigation||this.navigateToSyncWithBrowser(this.location.path(!0),fl,this.stateManager.restoredState(),{replaceUrl:!0})}setUpLocationChangeListener(){this.nonRouterCurrentEntryChangeSubscription??=this.stateManager.registerNonRouterCurrentEntryChangeListener((e,r,i,o,a)=>{this.navigateToSyncWithBrowser(e,i,r,o,a)})}navigateToSyncWithBrowser(e,r,i,o,a){let s=i?.navigationId?i:null,l=i?.\u0275routerUrl??e;if(i?.\u0275routerUrl&&(o=X(y({},o),{browserUrl:e})),i){let d=y({},i);delete d.navigationId,delete d.\u0275routerPageId,delete d.\u0275routerUrl,Object.keys(d).length!==0&&(o.state=d)}let c=this.parseUrl(l);this.scheduleNavigation(c,r,s,o,a).catch(d=>{this.disposed||this.injector.get(rn)(d)})}get url(){return this.serializeUrl(this.currentUrlTree)}getCurrentNavigation(){return te(this.navigationTransitions.currentNavigation)}get lastSuccessfulNavigation(){return this.navigationTransitions.lastSuccessfulNavigation}resetConfig(e){this.config=e.map(hb),this.navigated=!1}ngOnDestroy(){this.dispose()}dispose(){this._events.unsubscribe(),this.navigationTransitions.complete(),this.nonRouterCurrentEntryChangeSubscription?.unsubscribe(),this.nonRouterCurrentEntryChangeSubscription=void 0,this.disposed=!0,this.eventsSubscription.unsubscribe()}createUrlTree(e,r={}){let{relativeTo:i,queryParams:o,fragment:a,queryParamsHandling:s,preserveFragment:l}=r,c=l?this.currentUrlTree.fragment:a,d=null;switch(s??this.options.defaultQueryParamsHandling){case"merge":d=y(y({},this.currentUrlTree.queryParams),o);break;case"preserve":d=this.currentUrlTree.queryParams;break;default:d=o||null}let u;try{let p=i?i.snapshot:this.routerState.snapshot.root;u=Rw(p)}catch{(typeof e[0]!="string"||e[0][0]!=="/")&&(e=[]),u=this.currentUrlTree.root}return Ow(u,e,d,c??null,this.urlSerializer)}navigateByUrl(e,r={skipLocationChange:!1}){let i=ci(e)?e:this.parseUrl(e),o=this.urlHandlingStrategy.merge(i,this.rawUrlTree);return this.scheduleNavigation(o,fl,null,r)}navigate(e,r={skipLocationChange:!1}){return $1(e),this.navigateByUrl(this.createUrlTree(e,r),r)}serializeUrl(e){return this.urlSerializer.serialize(e)}parseUrl(e){try{return this.urlSerializer.parse(e)}catch{return this.console.warn(qn(4018,!1)),this.urlSerializer.parse("/")}}isActive(e,r){let i;if(r===!0?i=y({},db):r===!1?i=y({},ha):i=y(y({},ha),r),ci(e))return Vu(this.currentUrlTree,e,i);let o=this.parseUrl(e);return Vu(this.currentUrlTree,o,i)}scheduleNavigation(e,r,i,o,a,s){if(this.disposed)return Promise.resolve(!1);let l,c,d;s?(l=s.resolve,c=s.reject,d=s.promise):d=new Promise((p,m)=>{l=p,c=m});let u=this.pendingTasks.add();return vb(this,()=>{queueMicrotask(()=>this.pendingTasks.remove(u))}),this.navigationTransitions.handleNavigationRequest({source:r,restoredState:i,currentUrlTree:this.currentUrlTree,currentRawUrl:this.currentUrlTree,rawUrl:e,extras:o,hasUAVisualTransition:a,resolve:l,reject:c,promise:d,currentSnapshot:this.routerState.snapshot,currentRouterState:this.routerState}),d.catch(Promise.reject.bind(Promise))}static \u0275fac=function(r){return new(r||t)};static \u0275prov=M({token:t,factory:t.\u0275fac})}return t})();function $1(t){for(let n=0;n<t.length;n++)if(t[n]==null)throw new S(4008,!1)}var G1=(()=>{class t{router=f(uo);stateManager=f(af);fragment=Z("");queryParams=Z({});path=Z("");serializer=f(_a);constructor(){this.updateState(),this.router.events?.subscribe(e=>{e instanceof Bn&&this.updateState()})}updateState(){let{fragment:e,root:r,queryParams:i}=this.stateManager.getCurrentUrlTree();this.fragment.set(e),this.queryParams.set(i),this.path.set(this.serializer.serialize(new Ht(r)))}static \u0275fac=function(r){return new(r||t)};static \u0275prov=M({token:t,factory:t.\u0275fac})}return t})(),wa=(()=>{class t{router;route;tabIndexAttribute;renderer;el;locationStrategy;hrefAttributeValue=f(new Sn("href"),{optional:!0});reactiveHref=du(()=>{if(!this.isAnchorElement)return this.hrefAttributeValue;this.reactiveRouterState.path(),this._preserveFragment()&&this.reactiveRouterState.fragment();let e=r=>r==="preserve"||r==="merge";return(e(this._queryParamsHandling())||e(this.options?.defaultQueryParamsHandling))&&this.reactiveRouterState.queryParams(),this.computeHref(this.createUrlTree())});get href(){return te(this.reactiveHref)}set href(e){this.reactiveHref.set(e)}set target(e){this._target.set(e)}get target(){return te(this._target)}_target=Z(void 0);set queryParams(e){this._queryParams.set(e)}get queryParams(){return te(this._queryParams)}_queryParams=Z(void 0,{equal:()=>!1});set fragment(e){this._fragment.set(e)}get fragment(){return te(this._fragment)}_fragment=Z(void 0);set queryParamsHandling(e){this._queryParamsHandling.set(e)}get queryParamsHandling(){return te(this._queryParamsHandling)}_queryParamsHandling=Z(void 0);set state(e){this._state.set(e)}get state(){return te(this._state)}_state=Z(void 0,{equal:()=>!1});set info(e){this._info.set(e)}get info(){return te(this._info)}_info=Z(void 0,{equal:()=>!1});set relativeTo(e){this._relativeTo.set(e)}get relativeTo(){return te(this._relativeTo)}_relativeTo=Z(void 0);set preserveFragment(e){this._preserveFragment.set(e)}get preserveFragment(){return te(this._preserveFragment)}_preserveFragment=Z(!1);set skipLocationChange(e){this._skipLocationChange.set(e)}get skipLocationChange(){return te(this._skipLocationChange)}_skipLocationChange=Z(!1);set replaceUrl(e){this._replaceUrl.set(e)}get replaceUrl(){return te(this._replaceUrl)}_replaceUrl=Z(!1);browserUrl=no(void 0);isAnchorElement;onChanges=new D;applicationErrorHandler=f(rn);options=f(Ca,{optional:!0});reactiveRouterState=f(G1);constructor(e,r,i,o,a,s){this.router=e,this.route=r,this.tabIndexAttribute=i,this.renderer=o,this.el=a,this.locationStrategy=s;let l=a.nativeElement.tagName?.toLowerCase();this.isAnchorElement=l==="a"||l==="area"||!!(typeof customElements=="object"&&customElements.get(l)?.observedAttributes?.includes?.("href"))}setTabIndexIfNotOnNativeEl(e){this.tabIndexAttribute!=null||this.isAnchorElement||this.applyAttributeValue("tabindex",e)}ngOnChanges(e){this.onChanges.next(this)}routerLinkInput=Z(null);set routerLink(e){e==null?(this.routerLinkInput.set(null),this.setTabIndexIfNotOnNativeEl(null)):(ci(e)?this.routerLinkInput.set(e):this.routerLinkInput.set(Array.isArray(e)?e:[e]),this.setTabIndexIfNotOnNativeEl("0"))}onClick(e,r,i,o,a){let s=this.urlTree;if(s===null||this.isAnchorElement&&(e!==0||r||i||o||a||typeof this.target=="string"&&this.target!="_self"))return!0;let l=this.browserUrl(),c=y({skipLocationChange:this.skipLocationChange,replaceUrl:this.replaceUrl,state:this.state,info:this.info},l!==void 0&&{browserUrl:l});return this.router.navigateByUrl(s,c)?.catch(d=>{this.applicationErrorHandler(d)}),!this.isAnchorElement}ngOnDestroy(){}applyAttributeValue(e,r){let i=this.renderer,o=this.el.nativeElement;r!==null?i.setAttribute(o,e,r):i.removeAttribute(o,e)}createUrlTree(){let e=this.routerLinkInput();return e===null||!this.router.createUrlTree?null:ci(e)?e:this.router.createUrlTree(e,{relativeTo:this._relativeTo()!==void 0?this._relativeTo():this.route,queryParams:this._queryParams(),fragment:this._fragment(),queryParamsHandling:this._queryParamsHandling(),preserveFragment:this._preserveFragment()})}get urlTree(){return te(()=>this.createUrlTree())}computeHref(e){return e!==null&&this.locationStrategy?this.locationStrategy?.prepareExternalUrl(this.router.serializeUrl(e))??"":null}static \u0275fac=function(r){return new(r||t)(R(uo),R(Pr),Fs("tabindex"),R(Te),R(V),R(sa))};static \u0275dir=I({type:t,selectors:[["","routerLink",""]],hostVars:2,hostBindings:function(r,i){r&1&&ge("click",function(a){return i.onClick(a.button,a.ctrlKey,a.shiftKey,a.altKey,a.metaKey)}),r&2&&ve("href",i.reactiveHref(),Fh)("target",i._target())},inputs:{target:"target",queryParams:"queryParams",fragment:"fragment",queryParamsHandling:"queryParamsHandling",state:"state",info:"info",relativeTo:"relativeTo",preserveFragment:[2,"preserveFragment","preserveFragment",T],skipLocationChange:[2,"skipLocationChange","skipLocationChange",T],replaceUrl:[2,"replaceUrl","replaceUrl",T],browserUrl:[1,"browserUrl"],routerLink:"routerLink"},features:[Le]})}return t})(),yb=(()=>{class t{router;element;renderer;cdr;links;classes=[];routerEventsSubscription;linkInputChangesSubscription;_isActive=!1;get isActive(){return this._isActive}routerLinkActiveOptions={exact:!1};ariaCurrentWhenActive;isActiveChange=new F;link=f(wa,{optional:!0});constructor(e,r,i,o){this.router=e,this.element=r,this.renderer=i,this.cdr=o,this.routerEventsSubscription=e.events.subscribe(a=>{a instanceof Bn&&this.update()})}ngAfterContentInit(){G(this.links.changes,G(null)).pipe(qr()).subscribe(e=>{this.update(),this.subscribeToEachLinkOnChanges()})}subscribeToEachLinkOnChanges(){this.linkInputChangesSubscription?.unsubscribe();let e=[...this.links.toArray(),this.link].filter(r=>!!r).map(r=>r.onChanges);this.linkInputChangesSubscription=He(e).pipe(qr()).subscribe(r=>{this._isActive!==this.isLinkActive(this.router)(r)&&this.update()})}set routerLinkActive(e){let r=e==null?[]:(Array.isArray(e)?e:e.split(" ")).filter(i=>!!i);for(let i of this.classes)r.includes(i)||this.renderer.removeClass(this.element.nativeElement,i);this.classes=r}ngOnChanges(e){this.update()}ngOnDestroy(){this.routerEventsSubscription.unsubscribe(),this.linkInputChangesSubscription?.unsubscribe()}update(){!this.links||!this.router.navigated||this.routerLinkActiveOptions===null&&!this._isActive||queueMicrotask(()=>{let e=this.hasActiveLinks();this.classes.forEach(r=>{e?this.renderer.addClass(this.element.nativeElement,r):this.renderer.removeClass(this.element.nativeElement,r)}),e&&this.ariaCurrentWhenActive!==void 0?this.renderer.setAttribute(this.element.nativeElement,"aria-current",this.ariaCurrentWhenActive.toString()):this.renderer.removeAttribute(this.element.nativeElement,"aria-current"),this._isActive!==e&&(this._isActive=e,this.cdr.markForCheck(),this.isActiveChange.emit(e))})}isLinkActive(e){let r=this.routerLinkActiveOptions;if(r===null)return()=>!1;let i;return r===void 0?i=y({},ha):q1(r)?i=r:r.exact??!1?i=y({},db):i=y({},ha),o=>{let a=o.urlTree;return a?te(ub(a,e,i)):!1}}hasActiveLinks(){let e=this.isLinkActive(this.router);return this.link&&e(this.link)||this.links.some(e)}static \u0275fac=function(r){return new(r||t)(R(uo),R(V),R(Te),R(Ve))};static \u0275dir=I({type:t,selectors:[["","routerLinkActive",""]],contentQueries:function(r,i,o){if(r&1&&Et(o,wa,5),r&2){let a;J(a=ee())&&(i.links=a)}},inputs:{routerLinkActiveOptions:"routerLinkActiveOptions",ariaCurrentWhenActive:"ariaCurrentWhenActive",routerLinkActive:"routerLinkActive"},outputs:{isActiveChange:"isActiveChange"},exportAs:["routerLinkActive"],features:[Le]})}return t})();function q1(t){let n=t;return!!(n.paths||n.matrixParams||n.queryParams||n.fragment)}var Y1=new v("");function _b(t,...n){return yr([{provide:Il,multi:!0,useValue:t},{provide:Pr,useFactory:K1},{provide:zs,multi:!0,useFactory:Z1},n.map(e=>e.\u0275providers)])}function K1(){return f(uo).routerState.root}function Z1(){let t=f(pe);return n=>{let e=t.get(dn);if(n!==e.components[0])return;let r=t.get(uo),i=t.get(X1);t.get(Q1)===1&&r.initialNavigation(),t.get(J1,null,{optional:!0})?.setUpPreloading(),t.get(Y1,null,{optional:!0})?.init(),r.resetRootComponentType(e.componentTypes[0]),i.closed||(i.next(),i.complete(),i.unsubscribe())}}var X1=new v("",{factory:()=>new D}),Q1=new v("",{factory:()=>1});var J1=new v("");function Ml(t){return t.buttons===0||t.detail===0}function kl(t){let n=t.touches&&t.touches[0]||t.changedTouches&&t.changedTouches[0];return!!n&&n.identifier===-1&&(n.radiusX==null||n.radiusX===1)&&(n.radiusY==null||n.radiusY===1)}var xb;function dS(){if(xb==null){let t=typeof document<"u"?document.head:null;xb=!!(t&&(t.createShadowRoot||t.attachShadow))}return xb}function Cb(t){if(dS()){let n=t.getRootNode?t.getRootNode():null;if(typeof ShadowRoot<"u"&&ShadowRoot&&n instanceof ShadowRoot)return n}return null}function Mt(t){if(t.composedPath)try{return t.composedPath()[0]}catch{}return t.target}var wb;try{wb=typeof Intl<"u"&&Intl.v8BreakIterator}catch{wb=!1}var Ae=(()=>{class t{_platformId=f(Yi);isBrowser=this._platformId?UC(this._platformId):typeof document=="object"&&!!document;EDGE=this.isBrowser&&/(edge)/i.test(navigator.userAgent);TRIDENT=this.isBrowser&&/(msie|trident)/i.test(navigator.userAgent);BLINK=this.isBrowser&&!!(window.chrome||wb)&&typeof CSS<"u"&&!this.EDGE&&!this.TRIDENT;WEBKIT=this.isBrowser&&/AppleWebKit/i.test(navigator.userAgent)&&!this.BLINK&&!this.EDGE&&!this.TRIDENT;IOS=this.isBrowser&&/iPad|iPhone|iPod/.test(navigator.userAgent)&&!("MSStream"in window);FIREFOX=this.isBrowser&&/(firefox|minefield)/i.test(navigator.userAgent);ANDROID=this.isBrowser&&/android/i.test(navigator.userAgent)&&!this.TRIDENT;SAFARI=this.isBrowser&&/safari/i.test(navigator.userAgent)&&this.WEBKIT;static \u0275fac=function(r){return new(r||t)};static \u0275prov=M({token:t,factory:t.\u0275fac})}return t})();var Nl;function uS(){if(Nl==null&&typeof window<"u")try{window.addEventListener("test",null,Object.defineProperty({},"passive",{get:()=>Nl=!0}))}finally{Nl=Nl||!1}return Nl}function Sa(t){return uS()?t:!!t.capture}function fo(t,n=0){return fS(t)?Number(t):arguments.length===2?n:0}function fS(t){return!isNaN(parseFloat(t))&&!isNaN(Number(t))}function pn(t){return t instanceof V?t.nativeElement:t}var mS=new v("cdk-input-modality-detector-options"),pS={ignoreKeys:[18,17,224,91,16]},hS=650,Sb={passive:!0,capture:!0},gS=(()=>{class t{_platform=f(Ae);_listenerCleanups;modalityDetected;modalityChanged;get mostRecentModality(){return this._modality.value}_mostRecentTarget=null;_modality=new rt(null);_options;_lastTouchMs=0;_onKeydown=e=>{this._options?.ignoreKeys?.some(r=>r===e.keyCode)||(this._modality.next("keyboard"),this._mostRecentTarget=Mt(e))};_onMousedown=e=>{Date.now()-this._lastTouchMs<hS||(this._modality.next(Ml(e)?"keyboard":"mouse"),this._mostRecentTarget=Mt(e))};_onTouchstart=e=>{if(kl(e)){this._modality.next("keyboard");return}this._lastTouchMs=Date.now(),this._modality.next("touch"),this._mostRecentTarget=Mt(e)};constructor(){let e=f(A),r=f(K),i=f(mS,{optional:!0});if(this._options=y(y({},pS),i),this.modalityDetected=this._modality.pipe(Im(1)),this.modalityChanged=this.modalityDetected.pipe(Vc()),this._platform.isBrowser){let o=f(st).createRenderer(null,null);this._listenerCleanups=e.runOutsideAngular(()=>[o.listen(r,"keydown",this._onKeydown,Sb),o.listen(r,"mousedown",this._onMousedown,Sb),o.listen(r,"touchstart",this._onTouchstart,Sb)])}}ngOnDestroy(){this._modality.complete(),this._listenerCleanups?.forEach(e=>e())}static \u0275fac=function(r){return new(r||t)};static \u0275prov=M({token:t,factory:t.\u0275fac})}return t})(),Tl=(function(t){return t[t.IMMEDIATE=0]="IMMEDIATE",t[t.EVENTUAL=1]="EVENTUAL",t})(Tl||{}),bS=new v("cdk-focus-monitor-default-options"),sf=Sa({passive:!0,capture:!0}),Al=(()=>{class t{_ngZone=f(A);_platform=f(Ae);_inputModalityDetector=f(gS);_origin=null;_lastFocusOrigin=null;_windowFocused=!1;_windowFocusTimeoutId;_originTimeoutId;_originFromTouchInteraction=!1;_elementInfo=new Map;_monitoredElementCount=0;_rootNodeFocusListenerCount=new Map;_detectionMode;_windowFocusListener=()=>{this._windowFocused=!0,this._windowFocusTimeoutId=setTimeout(()=>this._windowFocused=!1)};_document=f(K);_stopInputModalityDetector=new D;constructor(){let e=f(bS,{optional:!0});this._detectionMode=e?.detectionMode||Tl.IMMEDIATE}_rootNodeFocusAndBlurListener=e=>{let r=Mt(e);for(let i=r;i;i=i.parentElement)e.type==="focus"?this._onFocus(e,i):this._onBlur(e,i)};monitor(e,r=!1){let i=pn(e);if(!this._platform.isBrowser||i.nodeType!==1)return G();let o=Cb(i)||this._document,a=this._elementInfo.get(i);if(a)return r&&(a.checkChildren=!0),a.subject;let s={checkChildren:r,subject:new D,rootNode:o};return this._elementInfo.set(i,s),this._registerGlobalListeners(s),s.subject}stopMonitoring(e){let r=pn(e),i=this._elementInfo.get(r);i&&(i.subject.complete(),this._setClasses(r),this._elementInfo.delete(r),this._removeGlobalListeners(i))}focusVia(e,r,i){let o=pn(e),a=this._document.activeElement;o===a?this._getClosestElementsInfo(o).forEach(([s,l])=>this._originChanged(s,r,l)):(this._setOrigin(r),typeof o.focus=="function"&&o.focus(i))}ngOnDestroy(){this._elementInfo.forEach((e,r)=>this.stopMonitoring(r))}_getWindow(){return this._document.defaultView||window}_getFocusOrigin(e){return this._origin?this._originFromTouchInteraction?this._shouldBeAttributedToTouch(e)?"touch":"program":this._origin:this._windowFocused&&this._lastFocusOrigin?this._lastFocusOrigin:e&&this._isLastInteractionFromInputLabel(e)?"mouse":"program"}_shouldBeAttributedToTouch(e){return this._detectionMode===Tl.EVENTUAL||!!e?.contains(this._inputModalityDetector._mostRecentTarget)}_setClasses(e,r){e.classList.toggle("cdk-focused",!!r),e.classList.toggle("cdk-touch-focused",r==="touch"),e.classList.toggle("cdk-keyboard-focused",r==="keyboard"),e.classList.toggle("cdk-mouse-focused",r==="mouse"),e.classList.toggle("cdk-program-focused",r==="program")}_setOrigin(e,r=!1){this._ngZone.runOutsideAngular(()=>{if(this._origin=e,this._originFromTouchInteraction=e==="touch"&&r,this._detectionMode===Tl.IMMEDIATE){clearTimeout(this._originTimeoutId);let i=this._originFromTouchInteraction?hS:1;this._originTimeoutId=setTimeout(()=>this._origin=null,i)}})}_onFocus(e,r){let i=this._elementInfo.get(r),o=Mt(e);!i||!i.checkChildren&&r!==o||this._originChanged(r,this._getFocusOrigin(o),i)}_onBlur(e,r){let i=this._elementInfo.get(r);!i||i.checkChildren&&e.relatedTarget instanceof Node&&r.contains(e.relatedTarget)||(this._setClasses(r),this._emitOrigin(i,null))}_emitOrigin(e,r){e.subject.observers.length&&this._ngZone.run(()=>e.subject.next(r))}_registerGlobalListeners(e){if(!this._platform.isBrowser)return;let r=e.rootNode,i=this._rootNodeFocusListenerCount.get(r)||0;i||this._ngZone.runOutsideAngular(()=>{r.addEventListener("focus",this._rootNodeFocusAndBlurListener,sf),r.addEventListener("blur",this._rootNodeFocusAndBlurListener,sf)}),this._rootNodeFocusListenerCount.set(r,i+1),++this._monitoredElementCount===1&&(this._ngZone.runOutsideAngular(()=>{this._getWindow().addEventListener("focus",this._windowFocusListener)}),this._inputModalityDetector.modalityDetected.pipe(pt(this._stopInputModalityDetector)).subscribe(o=>{this._setOrigin(o,!0)}))}_removeGlobalListeners(e){let r=e.rootNode;if(this._rootNodeFocusListenerCount.has(r)){let i=this._rootNodeFocusListenerCount.get(r);i>1?this._rootNodeFocusListenerCount.set(r,i-1):(r.removeEventListener("focus",this._rootNodeFocusAndBlurListener,sf),r.removeEventListener("blur",this._rootNodeFocusAndBlurListener,sf),this._rootNodeFocusListenerCount.delete(r))}--this._monitoredElementCount||(this._getWindow().removeEventListener("focus",this._windowFocusListener),this._stopInputModalityDetector.next(),clearTimeout(this._windowFocusTimeoutId),clearTimeout(this._originTimeoutId))}_originChanged(e,r,i){this._setClasses(e,r),this._emitOrigin(i,r),this._lastFocusOrigin=r}_getClosestElementsInfo(e){let r=[];return this._elementInfo.forEach((i,o)=>{(o===e||i.checkChildren&&o.contains(e))&&r.push([o,i])}),r}_isLastInteractionFromInputLabel(e){let{_mostRecentTarget:r,mostRecentModality:i}=this._inputModalityDetector;if(i!=="mouse"||!r||r===e||e.nodeName!=="INPUT"&&e.nodeName!=="TEXTAREA"||e.disabled)return!1;let o=e.labels;if(o){for(let a=0;a<o.length;a++)if(o[a].contains(r))return!0}return!1}static \u0275fac=function(r){return new(r||t)};static \u0275prov=M({token:t,factory:t.\u0275fac})}return t})();var lf=new WeakMap,yt=(()=>{class t{_appRef;_injector=f(pe);_environmentInjector=f(Re);load(e){let r=this._appRef=this._appRef||this._injector.get(dn),i=lf.get(r);i||(i={loaders:new Set,refs:[]},lf.set(r,i),r.onDestroy(()=>{lf.get(r)?.refs.forEach(o=>o.destroy()),lf.delete(r)})),i.loaders.has(e)||(i.loaders.add(e),i.refs.push(fu(e,{environmentInjector:this._environmentInjector})))}static \u0275fac=function(r){return new(r||t)};static \u0275prov=M({token:t,factory:t.\u0275fac})}return t})();var Eb=(()=>{class t{static \u0275fac=function(r){return new(r||t)};static \u0275cmp=k({type:t,selectors:[["ng-component"]],exportAs:["cdkVisuallyHidden"],decls:0,vars:0,template:function(r,i){},styles:[`.cdk-visually-hidden {
  border: 0;
  clip: rect(0 0 0 0);
  height: 1px;
  margin: -1px;
  overflow: hidden;
  padding: 0;
  position: absolute;
  width: 1px;
  white-space: nowrap;
  outline: 0;
  -webkit-appearance: none;
  -moz-appearance: none;
  left: 0;
}
[dir=rtl] .cdk-visually-hidden {
  left: auto;
  right: 0;
}
`],encapsulation:2})}return t})(),cf;function eF(){if(cf===void 0&&(cf=null,typeof window<"u")){let t=window;if(t.trustedTypes!==void 0)try{cf=t.trustedTypes.createPolicy("angular#components",{createHTML:n=>n})}catch(n){console.error(n)}}return cf}function mo(t){return eF()?.createHTML(t)||t}function vS(t,n,e){let r=e.sanitize(Se.HTML,n);t.innerHTML=mo(r||"")}function Db(t){return Array.isArray(t)?t:[t]}var yS=new Set,po,Ib=(()=>{class t{_platform=f(Ae);_nonce=f(ri,{optional:!0});_matchMedia;constructor(){this._matchMedia=this._platform.isBrowser&&window.matchMedia?window.matchMedia.bind(window):nF}matchMedia(e){return(this._platform.WEBKIT||this._platform.BLINK)&&tF(e,this._nonce),this._matchMedia(e)}static \u0275fac=function(r){return new(r||t)};static \u0275prov=M({token:t,factory:t.\u0275fac})}return t})();function tF(t,n){if(!yS.has(t))try{po||(po=document.createElement("style"),n&&po.setAttribute("nonce",n),po.setAttribute("type","text/css"),document.head.appendChild(po)),po.sheet&&(po.sheet.insertRule(`@media ${t.replace(/[{}]/g,"")} {body{ }}`,0),yS.add(t))}catch(e){console.error(e)}}function nF(t){return{matches:t==="all"||t==="",media:t,addListener:()=>{},removeListener:()=>{}}}var rF=(()=>{class t{create(e){return typeof MutationObserver>"u"?null:new MutationObserver(e)}static \u0275fac=function(r){return new(r||t)};static \u0275prov=M({token:t,factory:t.\u0275fac})}return t})();var _S=(()=>{class t{static \u0275fac=function(r){return new(r||t)};static \u0275mod=j({type:t});static \u0275inj=L({providers:[rF]})}return t})();var xS=new v("liveAnnouncerElement",{providedIn:"root",factory:()=>null}),CS=new v("LIVE_ANNOUNCER_DEFAULT_OPTIONS"),iF=0,Mb=(()=>{class t{_ngZone=f(A);_defaultOptions=f(CS,{optional:!0});_liveElement;_document=f(K);_sanitizer=f(cl);_previousTimeout;_currentPromise;_currentResolve;constructor(){let e=f(xS,{optional:!0});this._liveElement=e||this._createLiveElement()}announce(e,...r){let i=this._defaultOptions,o,a;return r.length===1&&typeof r[0]=="number"?a=r[0]:[o,a]=r,this.clear(),clearTimeout(this._previousTimeout),o||(o=i&&i.politeness?i.politeness:"polite"),a==null&&i&&(a=i.duration),this._liveElement.setAttribute("aria-live",o),this._liveElement.id&&this._exposeAnnouncerToModals(this._liveElement.id),this._ngZone.runOutsideAngular(()=>(this._currentPromise||(this._currentPromise=new Promise(s=>this._currentResolve=s)),clearTimeout(this._previousTimeout),this._previousTimeout=setTimeout(()=>{!e||typeof e=="string"?this._liveElement.textContent=e:vS(this._liveElement,e,this._sanitizer),typeof a=="number"&&(this._previousTimeout=setTimeout(()=>this.clear(),a)),this._currentResolve?.(),this._currentPromise=this._currentResolve=void 0},100),this._currentPromise))}clear(){this._liveElement&&(this._liveElement.textContent="")}ngOnDestroy(){clearTimeout(this._previousTimeout),this._liveElement?.remove(),this._liveElement=null,this._currentResolve?.(),this._currentPromise=this._currentResolve=void 0}_createLiveElement(){let e="cdk-live-announcer-element",r=this._document.getElementsByClassName(e),i=this._document.createElement("div");for(let o=0;o<r.length;o++)r[o].remove();return i.classList.add(e),i.classList.add("cdk-visually-hidden"),i.setAttribute("aria-atomic","true"),i.setAttribute("aria-live","polite"),i.id=`cdk-live-announcer-${iF++}`,this._document.body.appendChild(i),i}_exposeAnnouncerToModals(e){let r=this._document.querySelectorAll('body > .cdk-overlay-container [aria-modal="true"]');for(let i=0;i<r.length;i++){let o=r[i],a=o.getAttribute("aria-owns");a?a.indexOf(e)===-1&&o.setAttribute("aria-owns",a+" "+e):o.setAttribute("aria-owns",e)}}static \u0275fac=function(r){return new(r||t)};static \u0275prov=M({token:t,factory:t.\u0275fac})}return t})();var oF=200,df=class{_letterKeyStream=new D;_items=[];_selectedItemIndex=-1;_pressedLetters=[];_skipPredicateFn;_selectedItem=new D;selectedItem=this._selectedItem;constructor(n,e){let r=typeof e?.debounceInterval=="number"?e.debounceInterval:oF;e?.skipPredicate&&(this._skipPredicateFn=e.skipPredicate),this.setItems(n),this._setupKeyHandler(r)}destroy(){this._pressedLetters=[],this._letterKeyStream.complete(),this._selectedItem.complete()}setCurrentSelectedItemIndex(n){this._selectedItemIndex=n}setItems(n){this._items=n}handleKey(n){let e=n.keyCode;n.key&&n.key.length===1?this._letterKeyStream.next(n.key.toLocaleUpperCase()):(e>=65&&e<=90||e>=48&&e<=57)&&this._letterKeyStream.next(String.fromCharCode(e))}isTyping(){return this._pressedLetters.length>0}reset(){this._pressedLetters=[]}_setupKeyHandler(n){this._letterKeyStream.pipe(ht(e=>this._pressedLetters.push(e)),Em(n),we(()=>this._pressedLetters.length>0),ce(()=>this._pressedLetters.join("").toLocaleUpperCase())).subscribe(e=>{for(let r=1;r<this._items.length+1;r++){let i=(this._selectedItemIndex+r)%this._items.length,o=this._items[i];if(!this._skipPredicateFn?.(o)&&o.getLabel?.().toLocaleUpperCase().trim().indexOf(e)===0){this._selectedItem.next(o);break}}this._pressedLetters=[]})}};function Mn(t,...n){return n.length?n.some(e=>t[e]):t.altKey||t.shiftKey||t.ctrlKey||t.metaKey}var Ea=class{_items;_activeItemIndex=Z(-1);_activeItem=Z(null);_wrap=!1;_typeaheadSubscription=be.EMPTY;_itemChangesSubscription;_vertical=!0;_horizontal=null;_allowedModifierKeys=[];_homeAndEnd=!1;_pageUpAndDown={enabled:!1,delta:10};_effectRef;_typeahead;_skipPredicateFn=n=>n.disabled;constructor(n,e){this._items=n,n instanceof Er?this._itemChangesSubscription=n.changes.subscribe(r=>this._itemsChanged(r.toArray())):At(n)&&(this._effectRef=on(()=>this._itemsChanged(n()),{injector:e}))}tabOut=new D;change=new D;skipPredicate(n){return this._skipPredicateFn=n,this}withWrap(n=!0){return this._wrap=n,this}withVerticalOrientation(n=!0){return this._vertical=n,this}withHorizontalOrientation(n){return this._horizontal=n,this}withAllowedModifierKeys(n){return this._allowedModifierKeys=n,this}withTypeAhead(n=200){this._typeaheadSubscription.unsubscribe();let e=this._getItemsArray();return this._typeahead=new df(e,{debounceInterval:typeof n=="number"?n:void 0,skipPredicate:r=>this._skipPredicateFn(r)}),this._typeaheadSubscription=this._typeahead.selectedItem.subscribe(r=>{this.setActiveItem(r)}),this}cancelTypeahead(){return this._typeahead?.reset(),this}withHomeAndEnd(n=!0){return this._homeAndEnd=n,this}withPageUpDown(n=!0,e=10){return this._pageUpAndDown={enabled:n,delta:e},this}setActiveItem(n){let e=this._activeItem();this.updateActiveItem(n),this._activeItem()!==e&&this.change.next(this._activeItemIndex())}onKeydown(n){let e=n.keyCode,i=["altKey","ctrlKey","metaKey","shiftKey"].every(o=>!n[o]||this._allowedModifierKeys.indexOf(o)>-1);switch(e){case 9:this.tabOut.next();return;case 40:if(this._vertical&&i){this.setNextItemActive();break}else return;case 38:if(this._vertical&&i){this.setPreviousItemActive();break}else return;case 39:if(this._horizontal&&i){this._horizontal==="rtl"?this.setPreviousItemActive():this.setNextItemActive();break}else return;case 37:if(this._horizontal&&i){this._horizontal==="rtl"?this.setNextItemActive():this.setPreviousItemActive();break}else return;case 36:if(this._homeAndEnd&&i){this.setFirstItemActive();break}else return;case 35:if(this._homeAndEnd&&i){this.setLastItemActive();break}else return;case 33:if(this._pageUpAndDown.enabled&&i){let o=this._activeItemIndex()-this._pageUpAndDown.delta;this._setActiveItemByIndex(o>0?o:0,1);break}else return;case 34:if(this._pageUpAndDown.enabled&&i){let o=this._activeItemIndex()+this._pageUpAndDown.delta,a=this._getItemsArray().length;this._setActiveItemByIndex(o<a?o:a-1,-1);break}else return;default:(i||Mn(n,"shiftKey"))&&this._typeahead?.handleKey(n);return}this._typeahead?.reset(),n.preventDefault()}get activeItemIndex(){return this._activeItemIndex()}get activeItem(){return this._activeItem()}isTyping(){return!!this._typeahead&&this._typeahead.isTyping()}setFirstItemActive(){this._setActiveItemByIndex(0,1)}setLastItemActive(){this._setActiveItemByIndex(this._getItemsArray().length-1,-1)}setNextItemActive(){this._activeItemIndex()<0?this.setFirstItemActive():this._setActiveItemByDelta(1)}setPreviousItemActive(){this._activeItemIndex()<0&&this._wrap?this.setLastItemActive():this._setActiveItemByDelta(-1)}updateActiveItem(n){let e=this._getItemsArray(),r=typeof n=="number"?n:e.indexOf(n),i=e[r];this._activeItem.set(i??null),this._activeItemIndex.set(r),this._typeahead?.setCurrentSelectedItemIndex(r)}destroy(){this._typeaheadSubscription.unsubscribe(),this._itemChangesSubscription?.unsubscribe(),this._effectRef?.destroy(),this._typeahead?.destroy(),this.tabOut.complete(),this.change.complete()}_setActiveItemByDelta(n){this._wrap?this._setActiveInWrapMode(n):this._setActiveInDefaultMode(n)}_setActiveInWrapMode(n){let e=this._getItemsArray();for(let r=1;r<=e.length;r++){let i=(this._activeItemIndex()+n*r+e.length)%e.length,o=e[i];if(!this._skipPredicateFn(o)){this.setActiveItem(i);return}}}_setActiveInDefaultMode(n){this._setActiveItemByIndex(this._activeItemIndex()+n,n)}_setActiveItemByIndex(n,e){let r=this._getItemsArray();if(r[n]){for(;this._skipPredicateFn(r[n]);)if(n+=e,!r[n])return;this.setActiveItem(n)}}_getItemsArray(){return At(this._items)?this._items():this._items instanceof Er?this._items.toArray():this._items}_itemsChanged(n){this._typeahead?.setItems(n);let e=this._activeItem();if(e){let r=n.indexOf(e);r>-1&&r!==this._activeItemIndex()&&(this._activeItemIndex.set(r),this._typeahead?.setCurrentSelectedItemIndex(r))}}};var Rl=class extends Ea{setActiveItem(n){this.activeItem&&this.activeItem.setInactiveStyles(),super.setActiveItem(n),this.activeItem&&this.activeItem.setActiveStyles()}};var Ol=class extends Ea{_origin="program";setFocusOrigin(n){return this._origin=n,this}setActiveItem(n){super.setActiveItem(n),this.activeItem&&this.activeItem.focus(this._origin)}};var DS=new Map,tt=class t{_appId=f(qi);static _infix=`a${Math.floor(Math.random()*1e5).toString()}`;getId(n,e=!1){this._appId!=="ng"&&(n+=this._appId);let r=DS.get(n);return r===void 0?r=0:r++,DS.set(n,r),`${n}${e?t._infix+"-":""}${r}`}static \u0275fac=function(e){return new(e||t)};static \u0275prov=M({token:t,factory:t.\u0275fac})};var ho;function IS(){if(ho==null){if(typeof document!="object"||!document||typeof Element!="function"||!Element)return ho=!1,ho;if(document.documentElement?.style&&"scrollBehavior"in document.documentElement.style)ho=!0;else{let t=Element.prototype.scrollTo;t?ho=!/\{\s*\[native code\]\s*\}/.test(t.toString()):ho=!1}}return ho}function Tb(){return typeof __karma__<"u"&&!!__karma__||typeof jasmine<"u"&&!!jasmine||typeof jest<"u"&&!!jest||typeof Mocha<"u"&&!!Mocha}var Da,MS=["color","button","checkbox","date","datetime-local","email","file","hidden","image","month","number","password","radio","range","reset","search","submit","tel","text","time","url","week"];function Ab(){if(Da)return Da;if(typeof document!="object"||!document)return Da=new Set(MS),Da;let t=document.createElement("input");return Da=new Set(MS.filter(n=>(t.setAttribute("type",n),t.type===n))),Da}var aF=new v("MATERIAL_ANIMATIONS"),kS=null;function sF(){return f(aF,{optional:!0})?.animationsDisabled||f(_s,{optional:!0})==="NoopAnimations"?"di-disabled":(kS??=f(Ib).matchMedia("(prefers-reduced-motion)").matches,kS?"reduced-motion":"enabled")}function _t(){return sF()!=="enabled"}function ot(t){return t==null?"":typeof t=="string"?t:`${t}px`}function Ia(t){return t!=null&&`${t}`!="false"}var zt=(function(t){return t[t.FADING_IN=0]="FADING_IN",t[t.VISIBLE=1]="VISIBLE",t[t.FADING_OUT=2]="FADING_OUT",t[t.HIDDEN=3]="HIDDEN",t})(zt||{}),Rb=class{_renderer;element;config;_animationForciblyDisabledThroughCss;state=zt.HIDDEN;constructor(n,e,r,i=!1){this._renderer=n,this.element=e,this.config=r,this._animationForciblyDisabledThroughCss=i}fadeOut(){this._renderer.fadeOutRipple(this)}},NS=Sa({passive:!0,capture:!0}),Ob=class{_events=new Map;addHandler(n,e,r,i){let o=this._events.get(e);if(o){let a=o.get(r);a?a.add(i):o.set(r,new Set([i]))}else this._events.set(e,new Map([[r,new Set([i])]])),n.runOutsideAngular(()=>{document.addEventListener(e,this._delegateEventHandler,NS)})}removeHandler(n,e,r){let i=this._events.get(n);if(!i)return;let o=i.get(e);o&&(o.delete(r),o.size===0&&i.delete(e),i.size===0&&(this._events.delete(n),document.removeEventListener(n,this._delegateEventHandler,NS)))}_delegateEventHandler=n=>{let e=Mt(n);e&&this._events.get(n.type)?.forEach((r,i)=>{(i===e||i.contains(e))&&r.forEach(o=>o.handleEvent(n))})}},Fl={enterDuration:225,exitDuration:150},lF=800,TS=Sa({passive:!0,capture:!0}),AS=["mousedown","touchstart"],RS=["mouseup","mouseleave","touchend","touchcancel"],cF=(()=>{class t{static \u0275fac=function(r){return new(r||t)};static \u0275cmp=k({type:t,selectors:[["ng-component"]],hostAttrs:["mat-ripple-style-loader",""],decls:0,vars:0,template:function(r,i){},styles:[`.mat-ripple {
  overflow: hidden;
  position: relative;
}
.mat-ripple:not(:empty) {
  transform: translateZ(0);
}

.mat-ripple.mat-ripple-unbounded {
  overflow: visible;
}

.mat-ripple-element {
  position: absolute;
  border-radius: 50%;
  pointer-events: none;
  transition: opacity, transform 0ms cubic-bezier(0, 0, 0.2, 1);
  transform: scale3d(0, 0, 0);
  background-color: var(--%NS%mat-ripple-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 10%, transparent));
}
@media (forced-colors: active) {
  .mat-ripple-element {
    display: none;
  }
}
.cdk-drag-preview .mat-ripple-element, .cdk-drag-placeholder .mat-ripple-element {
  display: none;
}
`],encapsulation:2})}return t})(),Pl=class t{_target;_ngZone;_platform;_containerElement;_triggerElement=null;_isPointerDown=!1;_activeRipples=new Map;_mostRecentTransientRipple=null;_lastTouchStartEvent;_pointerUpEventsRegistered=!1;_containerRect=null;static _eventManager=new Ob;constructor(n,e,r,i,o){this._target=n,this._ngZone=e,this._platform=i,i.isBrowser&&(this._containerElement=pn(r)),o&&o.get(yt).load(cF)}fadeInRipple(n,e,r={}){let i=this._containerRect=this._containerRect||this._containerElement.getBoundingClientRect(),o=y(y({},Fl),r.animation);r.centered&&(n=i.left+i.width/2,e=i.top+i.height/2);let a=r.radius||dF(n,e,i),s=n-i.left,l=e-i.top,c=o.enterDuration,d=document.createElement("div");d.classList.add("mat-ripple-element"),d.style.left=`${s-a}px`,d.style.top=`${l-a}px`,d.style.height=`${a*2}px`,d.style.width=`${a*2}px`,r.color!=null&&(d.style.backgroundColor=r.color),d.style.transitionDuration=`${c}ms`,this._containerElement.appendChild(d);let u=window.getComputedStyle(d),p=u.transitionProperty,m=u.transitionDuration,g=p==="none"||m==="0s"||m==="0s, 0s"||i.width===0&&i.height===0,C=new Rb(this,d,r,g);d.style.transform="scale3d(1, 1, 1)",C.state=zt.FADING_IN,r.persistent||(this._mostRecentTransientRipple=C);let E=null;return!g&&(c||o.exitDuration)&&this._ngZone.runOutsideAngular(()=>{let Y=()=>{E&&(E.fallbackTimer=null),clearTimeout(nt),this._finishRippleTransition(C)},oe=()=>this._destroyRipple(C),nt=setTimeout(oe,c+100);d.addEventListener("transitionend",Y),d.addEventListener("transitioncancel",oe),E={onTransitionEnd:Y,onTransitionCancel:oe,fallbackTimer:nt}}),this._activeRipples.set(C,E),(g||!c)&&this._finishRippleTransition(C),C}fadeOutRipple(n){if(n.state===zt.FADING_OUT||n.state===zt.HIDDEN)return;let e=n.element,r=y(y({},Fl),n.config.animation);e.style.transitionDuration=`${r.exitDuration}ms`,e.style.opacity="0",n.state=zt.FADING_OUT,(n._animationForciblyDisabledThroughCss||!r.exitDuration)&&this._finishRippleTransition(n)}fadeOutAll(){this._getActiveRipples().forEach(n=>n.fadeOut())}fadeOutAllNonPersistent(){this._getActiveRipples().forEach(n=>{n.config.persistent||n.fadeOut()})}setupTriggerEvents(n){let e=pn(n);!this._platform.isBrowser||!e||e===this._triggerElement||(this._removeTriggerEvents(),this._triggerElement=e,AS.forEach(r=>{t._eventManager.addHandler(this._ngZone,r,e,this)}))}handleEvent(n){n.type==="mousedown"?this._onMousedown(n):n.type==="touchstart"?this._onTouchStart(n):this._onPointerUp(),this._pointerUpEventsRegistered||(this._ngZone.runOutsideAngular(()=>{RS.forEach(e=>{this._triggerElement.addEventListener(e,this,TS)})}),this._pointerUpEventsRegistered=!0)}_finishRippleTransition(n){n.state===zt.FADING_IN?this._startFadeOutTransition(n):n.state===zt.FADING_OUT&&this._destroyRipple(n)}_startFadeOutTransition(n){let e=n===this._mostRecentTransientRipple,{persistent:r}=n.config;n.state=zt.VISIBLE,!r&&(!e||!this._isPointerDown)&&n.fadeOut()}_destroyRipple(n){let e=this._activeRipples.get(n)??null;this._activeRipples.delete(n),this._activeRipples.size||(this._containerRect=null),n===this._mostRecentTransientRipple&&(this._mostRecentTransientRipple=null),n.state=zt.HIDDEN,e!==null&&(n.element.removeEventListener("transitionend",e.onTransitionEnd),n.element.removeEventListener("transitioncancel",e.onTransitionCancel),e.fallbackTimer!==null&&clearTimeout(e.fallbackTimer)),n.element.remove()}_onMousedown(n){let e=Ml(n),r=this._lastTouchStartEvent&&Date.now()<this._lastTouchStartEvent+lF;!this._target.rippleDisabled&&!e&&!r&&(this._isPointerDown=!0,this.fadeInRipple(n.clientX,n.clientY,this._target.rippleConfig))}_onTouchStart(n){if(!this._target.rippleDisabled&&!kl(n)){this._lastTouchStartEvent=Date.now(),this._isPointerDown=!0;let e=n.changedTouches;if(e)for(let r=0;r<e.length;r++)this.fadeInRipple(e[r].clientX,e[r].clientY,this._target.rippleConfig)}}_onPointerUp(){this._isPointerDown&&(this._isPointerDown=!1,this._getActiveRipples().forEach(n=>{let e=n.state===zt.VISIBLE||n.config.terminateOnPointerUp&&n.state===zt.FADING_IN;!n.config.persistent&&e&&n.fadeOut()}))}_getActiveRipples(){return Array.from(this._activeRipples.keys())}_removeTriggerEvents(){let n=this._triggerElement;n&&(AS.forEach(e=>t._eventManager.removeHandler(e,n,this)),this._pointerUpEventsRegistered&&(RS.forEach(e=>n.removeEventListener(e,this,TS)),this._pointerUpEventsRegistered=!1))}};function dF(t,n,e){let r=Math.max(Math.abs(t-e.left),Math.abs(t-e.right)),i=Math.max(Math.abs(n-e.top),Math.abs(n-e.bottom));return Math.sqrt(r*r+i*i)}var Ll=new v("mat-ripple-global-options"),go=(()=>{class t{_elementRef=f(V);_animationsDisabled=_t();color;unbounded=!1;centered=!1;radius=0;animation;get disabled(){return this._disabled}set disabled(e){e&&this.fadeOutAllNonPersistent(),this._disabled=e,this._setupTriggerEventsIfEnabled()}_disabled=!1;get trigger(){return this._trigger||this._elementRef.nativeElement}set trigger(e){this._trigger=e,this._setupTriggerEventsIfEnabled()}_trigger;_rippleRenderer;_globalOptions;_isInitialized=!1;constructor(){let e=f(A),r=f(Ae),i=f(Ll,{optional:!0}),o=f(pe);this._globalOptions=i||{},this._rippleRenderer=new Pl(this,e,this._elementRef,r,o)}ngOnInit(){this._isInitialized=!0,this._setupTriggerEventsIfEnabled()}ngOnDestroy(){this._rippleRenderer._removeTriggerEvents()}fadeOutAll(){this._rippleRenderer.fadeOutAll()}fadeOutAllNonPersistent(){this._rippleRenderer.fadeOutAllNonPersistent()}get rippleConfig(){return{centered:this.centered,radius:this.radius,color:this.color,animation:y(y(y({},this._globalOptions.animation),this._animationsDisabled?{enterDuration:0,exitDuration:0}:{}),this.animation),terminateOnPointerUp:this._globalOptions.terminateOnPointerUp}}get rippleDisabled(){return this.disabled||!!this._globalOptions.disabled}_setupTriggerEventsIfEnabled(){!this.disabled&&this._isInitialized&&this._rippleRenderer.setupTriggerEvents(this.trigger)}launch(e,r=0,i){return typeof e=="number"?this._rippleRenderer.fadeInRipple(e,r,y(y({},this.rippleConfig),i)):this._rippleRenderer.fadeInRipple(0,0,y(y({},this.rippleConfig),e))}static \u0275fac=function(r){return new(r||t)};static \u0275dir=I({type:t,selectors:[["","mat-ripple",""],["","matRipple",""]],hostAttrs:[1,"mat-ripple"],hostVars:2,hostBindings:function(r,i){r&2&&ie("mat-ripple-unbounded",i.unbounded)},inputs:{color:[0,"matRippleColor","color"],unbounded:[0,"matRippleUnbounded","unbounded"],centered:[0,"matRippleCentered","centered"],radius:[0,"matRippleRadius","radius"],animation:[0,"matRippleAnimation","animation"],disabled:[0,"matRippleDisabled","disabled"],trigger:[0,"matRippleTrigger","trigger"]},exportAs:["matRipple"]})}return t})();var uF={capture:!0},fF=["focus","mousedown","mouseenter","touchstart"],Fb="mat-ripple-loader-uninitialized",Pb="mat-ripple-loader-class-name",OS="mat-ripple-loader-centered",uf="mat-ripple-loader-disabled",FS=(()=>{class t{_document=f(K);_animationsDisabled=_t();_globalRippleOptions=f(Ll,{optional:!0});_platform=f(Ae);_ngZone=f(A);_injector=f(pe);_eventCleanups;_hosts=new Map;constructor(){let e=f(st).createRenderer(null,null);this._eventCleanups=this._ngZone.runOutsideAngular(()=>fF.map(r=>e.listen(this._document,r,this._onInteraction,uF)))}ngOnDestroy(){let e=this._hosts.keys();for(let r of e)this.destroyRipple(r);this._eventCleanups.forEach(r=>r())}configureRipple(e,r){e.setAttribute(Fb,this._globalRippleOptions?.namespace??""),(r.className||!e.hasAttribute(Pb))&&e.setAttribute(Pb,r.className||""),r.centered&&e.setAttribute(OS,""),r.disabled&&e.setAttribute(uf,"")}setDisabled(e,r){let i=this._hosts.get(e);i?(i.target.rippleDisabled=r,!r&&!i.hasSetUpEvents&&(i.hasSetUpEvents=!0,i.renderer.setupTriggerEvents(e))):r?e.setAttribute(uf,""):e.removeAttribute(uf)}_onInteraction=e=>{let r=Mt(e);if(r instanceof HTMLElement){let i=r.closest(`[${Fb}="${this._globalRippleOptions?.namespace??""}"]`);i&&this._createRipple(i)}};_createRipple(e){if(!this._document||this._hosts.has(e))return;e.querySelector(".mat-ripple")?.remove();let r=this._document.createElement("span");r.classList.add("mat-ripple",e.getAttribute(Pb)),e.append(r);let i=this._globalRippleOptions,o=this._animationsDisabled?0:i?.animation?.enterDuration??Fl.enterDuration,a=this._animationsDisabled?0:i?.animation?.exitDuration??Fl.exitDuration,s={rippleDisabled:this._animationsDisabled||i?.disabled||e.hasAttribute(uf),rippleConfig:{centered:e.hasAttribute(OS),terminateOnPointerUp:i?.terminateOnPointerUp,animation:{enterDuration:o,exitDuration:a}}},l=new Pl(s,this._ngZone,r,this._platform,this._injector),c=!s.rippleDisabled;c&&l.setupTriggerEvents(e),this._hosts.set(e,{target:s,renderer:l,hasSetUpEvents:c}),e.removeAttribute(Fb)}destroyRipple(e){let r=this._hosts.get(e);r&&(r.renderer._removeTriggerEvents(),this._hosts.delete(e))}static \u0275fac=function(r){return new(r||t)};static \u0275prov=M({token:t,factory:t.\u0275fac})}return t})();var or=(()=>{class t{static \u0275fac=function(r){return new(r||t)};static \u0275cmp=k({type:t,selectors:[["structural-styles"]],decls:0,vars:0,template:function(r,i){},styles:[`.mat-focus-indicator {
  position: relative;
}
.mat-focus-indicator::before {
  top: 0;
  left: 0;
  right: 0;
  bottom: 0;
  position: absolute;
  box-sizing: border-box;
  pointer-events: none;
  display: var(--%NS%mat-focus-indicator-display, none);
  border-width: var(--%NS%mat-focus-indicator-border-width, 3px);
  border-style: var(--%NS%mat-focus-indicator-border-style, solid);
  border-color: var(--%NS%mat-focus-indicator-border-color, transparent);
  border-radius: var(--%NS%mat-focus-indicator-border-radius, 4px);
}
.mat-focus-indicator:focus-visible::before {
  content: "";
}

@media (forced-colors: active) {
  html {
    --%NS%mat-focus-indicator-display: block;
    --%NS%mat-focus-indicator-fallback-border-style: none;
  }
}
`],encapsulation:2})}return t})();var mF=new v("MAT_BUTTON_CONFIG");function PS(t){return t==null?void 0:bt(t)}var LS=(()=>{class t{_elementRef=f(V);_ngZone=f(A);_animationsDisabled=_t();_config=f(mF,{optional:!0});_focusMonitor=f(Al);_cleanupClick;_renderer=f(Te);_rippleLoader=f(FS);_isAnchor;_isFab=!1;color;get disableRipple(){return this._disableRipple}set disableRipple(e){this._disableRipple=e,this._updateRippleDisabled()}_disableRipple=!1;get disabled(){return this._disabled}set disabled(e){this._disabled=e,this._updateRippleDisabled()}_disabled=!1;ariaDisabled;disabledInteractive;tabIndex;set _tabindex(e){this.tabIndex=e}showProgress=no(!1,{transform:T});constructor(){f(yt).load(or);let e=this._elementRef.nativeElement;this._isAnchor=e.tagName==="A",this.disabledInteractive=this._config?.disabledInteractive??!1,this.color=this._config?.color??null,this._rippleLoader?.configureRipple(e,{className:"mat-mdc-button-ripple"})}ngAfterViewInit(){this._focusMonitor.monitor(this._elementRef,!0),this._isAnchor&&this._setupAsAnchor()}ngOnDestroy(){this._cleanupClick?.(),this._focusMonitor.stopMonitoring(this._elementRef),this._rippleLoader?.destroyRipple(this._elementRef.nativeElement)}focus(e="program",r){e?this._focusMonitor.focusVia(this._elementRef.nativeElement,e,r):this._elementRef.nativeElement.focus(r)}_getAriaDisabled(){return this.ariaDisabled!=null?this.ariaDisabled:this._isAnchor?this.disabled||null:this.disabled&&this.disabledInteractive?!0:null}_getDisabledAttribute(){return this.disabledInteractive||!this.disabled?null:!0}_updateRippleDisabled(){this._rippleLoader?.setDisabled(this._elementRef.nativeElement,this.disableRipple||this.disabled)}_getTabIndex(){return this._isAnchor?this.disabled&&!this.disabledInteractive?-1:this.tabIndex:this.tabIndex}_setupAsAnchor(){this._cleanupClick=this._ngZone.runOutsideAngular(()=>this._renderer.listen(this._elementRef.nativeElement,"click",e=>{this.disabled&&(e.preventDefault(),e.stopImmediatePropagation())}))}static \u0275fac=function(r){return new(r||t)};static \u0275dir=I({type:t,hostAttrs:[1,"mat-mdc-button-base"],hostVars:15,hostBindings:function(r,i){r&2&&(ve("disabled",i._getDisabledAttribute())("aria-disabled",i._getAriaDisabled())("tabindex",i._getTabIndex()),Yt(i.color?"mat-"+i.color:""),ie("mat-mdc-button-progress-indicator-shown",i.showProgress())("mat-mdc-button-disabled",i.disabled)("mat-mdc-button-disabled-interactive",i.disabledInteractive)("mat-unthemed",!i.color)("_mat-animation-noopable",i._animationsDisabled))},inputs:{color:"color",disableRipple:[2,"disableRipple","disableRipple",T],disabled:[2,"disabled","disabled",T],ariaDisabled:[2,"aria-disabled","ariaDisabled",T],disabledInteractive:[2,"disabledInteractive","disabledInteractive",T],tabIndex:[2,"tabIndex","tabIndex",PS],_tabindex:[2,"tabindex","_tabindex",PS],showProgress:[1,"showProgress"]}})}return t})();var pF=new v("cdk-dir-doc",{providedIn:"root",factory:()=>f(K)}),hF=/^(ar|ckb|dv|he|iw|fa|nqo|ps|sd|ug|ur|yi|.*[-_](Adlm|Arab|Hebr|Nkoo|Rohg|Thaa))(?!.*[-_](Latn|Cyrl)($|-|_))($|-|_)/i;function VS(t){let n=t?.toLowerCase()||"";return n==="auto"&&typeof navigator<"u"&&navigator?.language?hF.test(navigator.language)?"rtl":"ltr":n==="rtl"?"rtl":"ltr"}var kn=(()=>{class t{get value(){return this.valueSignal()}valueSignal=Z("ltr");change=new F;constructor(){let e=f(pF,{optional:!0});if(e){let r=e.body?e.body.dir:null,i=e.documentElement?e.documentElement.dir:null;this.valueSignal.set(VS(r||i||"ltr"))}}ngOnDestroy(){this.change.complete()}static \u0275fac=function(r){return new(r||t)};static \u0275prov=M({token:t,factory:t.\u0275fac})}return t})();var xe=(()=>{class t{static \u0275fac=function(r){return new(r||t)};static \u0275mod=j({type:t});static \u0275inj=L({})}return t})();var Ma=(()=>{class t{static \u0275fac=function(r){return new(r||t)};static \u0275mod=j({type:t});static \u0275inj=L({imports:[xe]})}return t})();var jS=new Map([["text",["mat-mdc-button"]],["filled",["mdc-button--unelevated","mat-mdc-unelevated-button"]],["elevated",["mdc-button--raised","mat-mdc-raised-button"]],["outlined",["mdc-button--outlined","mat-mdc-outlined-button"]],["tonal",["mat-tonal-button"]]]),ar=(()=>{class t extends LS{get appearance(){return this._appearance}set appearance(e){this.setAppearance(e||this._config?.defaultAppearance||"text")}_appearance=null;constructor(){super();let e=gF(this._elementRef.nativeElement);e&&this.setAppearance(e)}setAppearance(e){if(e===this._appearance)return;let r=this._elementRef.nativeElement.classList,i=this._appearance?jS.get(this._appearance):null,o=jS.get(e);i&&r.remove(...i),r.add(...o),this._appearance=e}static \u0275fac=function(r){return new(r||t)};static \u0275cmp=(function(){let e=[[["",8,"material-icons",3,"iconPositionEnd",""],["mat-icon",3,"iconPositionEnd",""],["","matButtonIcon","",3,"iconPositionEnd",""],["",8,"material-symbols-outlined",3,"iconPositionEnd",""],["",8,"material-symbols-rounded",3,"iconPositionEnd",""],["",8,"material-symbols-sharp",3,"iconPositionEnd",""]],"*",[["","iconPositionEnd","",8,"material-icons"],["mat-icon","iconPositionEnd",""],["","matButtonIcon","","iconPositionEnd",""],["","iconPositionEnd","",8,"material-symbols-outlined"],["","iconPositionEnd","",8,"material-symbols-rounded"],["","iconPositionEnd","",8,"material-symbols-sharp"]],[["","progressIndicator",""]]],r=[".material-icons:not([iconPositionEnd]), mat-icon:not([iconPositionEnd]), [matButtonIcon]:not([iconPositionEnd]), .material-symbols-outlined:not([iconPositionEnd]), .material-symbols-rounded:not([iconPositionEnd]), .material-symbols-sharp:not([iconPositionEnd])","*",".material-icons[iconPositionEnd], mat-icon[iconPositionEnd], [matButtonIcon][iconPositionEnd], .material-symbols-outlined[iconPositionEnd], .material-symbols-rounded[iconPositionEnd], .material-symbols-sharp[iconPositionEnd]","[progressIndicator]"];function i(o,a){o&1&&(We(0,"div",2),q(1,3),Ke())}return k({type:t,selectors:[["button","matButton",""],["a","matButton",""],["button","mat-button",""],["button","mat-raised-button",""],["button","mat-flat-button",""],["button","mat-stroked-button",""],["a","mat-button",""],["a","mat-raised-button",""],["a","mat-flat-button",""],["a","mat-stroked-button",""]],hostAttrs:[1,"mdc-button"],inputs:{appearance:[0,"matButton","appearance"]},exportAs:["matButton","matAnchor"],features:[Be],ngContentSelectors:r,decls:8,vars:5,consts:[[1,"mat-mdc-button-persistent-ripple"],[1,"mdc-button__label"],[1,"mat-mdc-button-progress-indicator-container"],[1,"mat-focus-indicator"],[1,"mat-mdc-button-touch-target"]],template:function(a,s){a&1&&(De(e),wn(0,"span",0),q(1),We(2,"span",1),q(3,1),Ke(),q(4,2),B(5,i,2,0,"div",2),wn(6,"span",3)(7,"span",4)),a&2&&(ie("mdc-button__ripple",!s._isFab)("mdc-fab__ripple",s._isFab),_(5),U(s.showProgress()?5:-1))},styles:[`.mat-mdc-button-base {
  text-decoration: none;
}
.mat-mdc-button-base .mat-icon {
  min-height: fit-content;
  flex-shrink: 0;
}
@media (hover: none) {
  .mat-mdc-button-base:hover > span.mat-mdc-button-persistent-ripple::before {
    opacity: 0;
  }
}

.mdc-button {
  -webkit-user-select: none;
  user-select: none;
  position: relative;
  display: inline-flex;
  align-items: center;
  justify-content: center;
  box-sizing: border-box;
  min-width: 64px;
  border: none;
  outline: none;
  line-height: inherit;
  -webkit-appearance: none;
  overflow: visible;
  vertical-align: middle;
  background: transparent;
  padding: 0 8px;
}
.mdc-button::-moz-focus-inner {
  padding: 0;
  border: 0;
}
.mdc-button:active {
  outline: none;
}
.mdc-button:hover {
  cursor: pointer;
}
.mdc-button:disabled {
  cursor: default;
  pointer-events: none;
}
.mdc-button[hidden] {
  display: none;
}
.mdc-button .mdc-button__label {
  position: relative;
}

.mat-mdc-button {
  padding: 0 var(--%NS%mat-button-text-horizontal-padding, 12px);
  height: var(--%NS%mat-button-text-container-height, 40px);
  font-family: var(--%NS%mat-button-text-label-text-font, var(--%NS%mat-sys-label-large-font));
  font-size: var(--%NS%mat-button-text-label-text-size, var(--%NS%mat-sys-label-large-size));
  letter-spacing: var(--%NS%mat-button-text-label-text-tracking, var(--%NS%mat-sys-label-large-tracking));
  text-transform: var(--%NS%mat-button-text-label-text-transform);
  font-weight: var(--%NS%mat-button-text-label-text-weight, var(--%NS%mat-sys-label-large-weight));
}
.mat-mdc-button, .mat-mdc-button .mdc-button__ripple {
  border-radius: var(--%NS%mat-button-text-container-shape, var(--%NS%mat-sys-corner-full));
}
.mat-mdc-button:not(:disabled) {
  color: var(--%NS%mat-button-text-label-text-color, var(--%NS%mat-sys-primary));
}
.mat-mdc-button[disabled], .mat-mdc-button.mat-mdc-button-disabled {
  cursor: default;
  pointer-events: none;
  color: var(--%NS%mat-button-text-disabled-label-text-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 38%, transparent));
}
.mat-mdc-button.mat-mdc-button-disabled-interactive {
  pointer-events: auto;
}
.mat-mdc-button:has(.material-icons, .material-symbols-outlined, .material-symbols-rounded,
.material-symbols-sharp, mat-icon, [matButtonIcon]) {
  padding: 0 var(--%NS%mat-button-text-with-icon-horizontal-padding, 16px);
}
.mat-mdc-button > .mat-icon {
  margin-right: var(--%NS%mat-button-text-icon-spacing, 8px);
  margin-left: var(--%NS%mat-button-text-icon-offset, -4px);
}
[dir=rtl] .mat-mdc-button > .mat-icon {
  margin-right: var(--%NS%mat-button-text-icon-offset, -4px);
  margin-left: var(--%NS%mat-button-text-icon-spacing, 8px);
}
.mat-mdc-button .mdc-button__label + .mat-icon {
  margin-right: var(--%NS%mat-button-text-icon-offset, -4px);
  margin-left: var(--%NS%mat-button-text-icon-spacing, 8px);
}
[dir=rtl] .mat-mdc-button .mdc-button__label + .mat-icon {
  margin-right: var(--%NS%mat-button-text-icon-spacing, 8px);
  margin-left: var(--%NS%mat-button-text-icon-offset, -4px);
}
.mat-mdc-button .mat-ripple-element {
  background-color: var(--%NS%mat-button-text-ripple-color, color-mix(in srgb, var(--%NS%mat-sys-primary) calc(var(--%NS%mat-sys-pressed-state-layer-opacity) * 100%), transparent));
}
.mat-mdc-button .mat-mdc-button-persistent-ripple::before {
  background-color: var(--%NS%mat-button-text-state-layer-color, var(--%NS%mat-sys-primary));
}
.mat-mdc-button.mat-mdc-button-disabled .mat-mdc-button-persistent-ripple::before {
  background-color: var(--%NS%mat-button-text-disabled-state-layer-color, var(--%NS%mat-sys-on-surface-variant));
}
.mat-mdc-button:hover > .mat-mdc-button-persistent-ripple::before {
  opacity: var(--%NS%mat-button-text-hover-state-layer-opacity, var(--%NS%mat-sys-hover-state-layer-opacity));
}
.mat-mdc-button.cdk-program-focused > .mat-mdc-button-persistent-ripple::before, .mat-mdc-button.cdk-keyboard-focused > .mat-mdc-button-persistent-ripple::before, .mat-mdc-button.mat-mdc-button-disabled-interactive:focus > .mat-mdc-button-persistent-ripple::before {
  opacity: var(--%NS%mat-button-text-focus-state-layer-opacity, var(--%NS%mat-sys-focus-state-layer-opacity));
}
.mat-mdc-button:active > .mat-mdc-button-persistent-ripple::before {
  opacity: var(--%NS%mat-button-text-pressed-state-layer-opacity, var(--%NS%mat-sys-pressed-state-layer-opacity));
}
.mat-mdc-button .mat-mdc-button-touch-target {
  position: absolute;
  top: 50%;
  height: var(--%NS%mat-button-text-touch-target-size, 48px);
  display: var(--%NS%mat-button-text-touch-target-display, block);
  left: 0;
  right: 0;
  transform: translateY(-50%);
}

.mat-mdc-unelevated-button {
  transition: box-shadow 280ms cubic-bezier(0.4, 0, 0.2, 1);
  height: var(--%NS%mat-button-filled-container-height, 40px);
  font-family: var(--%NS%mat-button-filled-label-text-font, var(--%NS%mat-sys-label-large-font));
  font-size: var(--%NS%mat-button-filled-label-text-size, var(--%NS%mat-sys-label-large-size));
  letter-spacing: var(--%NS%mat-button-filled-label-text-tracking, var(--%NS%mat-sys-label-large-tracking));
  text-transform: var(--%NS%mat-button-filled-label-text-transform);
  font-weight: var(--%NS%mat-button-filled-label-text-weight, var(--%NS%mat-sys-label-large-weight));
  padding: 0 var(--%NS%mat-button-filled-horizontal-padding, 24px);
}
.mat-mdc-unelevated-button > .mat-icon {
  margin-right: var(--%NS%mat-button-filled-icon-spacing, 8px);
  margin-left: var(--%NS%mat-button-filled-icon-offset, -8px);
}
[dir=rtl] .mat-mdc-unelevated-button > .mat-icon {
  margin-right: var(--%NS%mat-button-filled-icon-offset, -8px);
  margin-left: var(--%NS%mat-button-filled-icon-spacing, 8px);
}
.mat-mdc-unelevated-button .mdc-button__label + .mat-icon {
  margin-right: var(--%NS%mat-button-filled-icon-offset, -8px);
  margin-left: var(--%NS%mat-button-filled-icon-spacing, 8px);
}
[dir=rtl] .mat-mdc-unelevated-button .mdc-button__label + .mat-icon {
  margin-right: var(--%NS%mat-button-filled-icon-spacing, 8px);
  margin-left: var(--%NS%mat-button-filled-icon-offset, -8px);
}
.mat-mdc-unelevated-button .mat-ripple-element {
  background-color: var(--%NS%mat-button-filled-ripple-color, color-mix(in srgb, var(--%NS%mat-sys-on-primary) calc(var(--%NS%mat-sys-pressed-state-layer-opacity) * 100%), transparent));
}
.mat-mdc-unelevated-button .mat-mdc-button-persistent-ripple::before {
  background-color: var(--%NS%mat-button-filled-state-layer-color, var(--%NS%mat-sys-on-primary));
}
.mat-mdc-unelevated-button.mat-mdc-button-disabled .mat-mdc-button-persistent-ripple::before {
  background-color: var(--%NS%mat-button-filled-disabled-state-layer-color, var(--%NS%mat-sys-on-surface-variant));
}
.mat-mdc-unelevated-button:hover > .mat-mdc-button-persistent-ripple::before {
  opacity: var(--%NS%mat-button-filled-hover-state-layer-opacity, var(--%NS%mat-sys-hover-state-layer-opacity));
}
.mat-mdc-unelevated-button.cdk-program-focused > .mat-mdc-button-persistent-ripple::before, .mat-mdc-unelevated-button.cdk-keyboard-focused > .mat-mdc-button-persistent-ripple::before, .mat-mdc-unelevated-button.mat-mdc-button-disabled-interactive:focus > .mat-mdc-button-persistent-ripple::before {
  opacity: var(--%NS%mat-button-filled-focus-state-layer-opacity, var(--%NS%mat-sys-focus-state-layer-opacity));
}
.mat-mdc-unelevated-button:active > .mat-mdc-button-persistent-ripple::before {
  opacity: var(--%NS%mat-button-filled-pressed-state-layer-opacity, var(--%NS%mat-sys-pressed-state-layer-opacity));
}
.mat-mdc-unelevated-button .mat-mdc-button-touch-target {
  position: absolute;
  top: 50%;
  height: var(--%NS%mat-button-filled-touch-target-size, 48px);
  display: var(--%NS%mat-button-filled-touch-target-display, block);
  left: 0;
  right: 0;
  transform: translateY(-50%);
}
.mat-mdc-unelevated-button:not(:disabled) {
  color: var(--%NS%mat-button-filled-label-text-color, var(--%NS%mat-sys-on-primary));
  background-color: var(--%NS%mat-button-filled-container-color, var(--%NS%mat-sys-primary));
}
.mat-mdc-unelevated-button, .mat-mdc-unelevated-button .mdc-button__ripple {
  border-radius: var(--%NS%mat-button-filled-container-shape, var(--%NS%mat-sys-corner-full));
}
.mat-mdc-unelevated-button .mat-mdc-button-progress-indicator-container {
  --%NS%mat-progress-spinner-active-indicator-color: var(--%NS%mat-button-filled-progress-active-indicator-color, var(--%NS%mat-sys-on-primary));
}
.mat-mdc-unelevated-button[disabled], .mat-mdc-unelevated-button.mat-mdc-button-disabled {
  cursor: default;
  pointer-events: none;
  color: var(--%NS%mat-button-filled-disabled-label-text-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 38%, transparent));
  background-color: var(--%NS%mat-button-filled-disabled-container-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 12%, transparent));
}
.mat-mdc-unelevated-button.mat-mdc-button-disabled-interactive {
  pointer-events: auto;
}

.mat-mdc-raised-button {
  transition: box-shadow 280ms cubic-bezier(0.4, 0, 0.2, 1);
  box-shadow: var(--%NS%mat-button-protected-container-elevation-shadow, var(--%NS%mat-sys-level1));
  height: var(--%NS%mat-button-protected-container-height, 40px);
  font-family: var(--%NS%mat-button-protected-label-text-font, var(--%NS%mat-sys-label-large-font));
  font-size: var(--%NS%mat-button-protected-label-text-size, var(--%NS%mat-sys-label-large-size));
  letter-spacing: var(--%NS%mat-button-protected-label-text-tracking, var(--%NS%mat-sys-label-large-tracking));
  text-transform: var(--%NS%mat-button-protected-label-text-transform);
  font-weight: var(--%NS%mat-button-protected-label-text-weight, var(--%NS%mat-sys-label-large-weight));
  padding: 0 var(--%NS%mat-button-protected-horizontal-padding, 24px);
}
.mat-mdc-raised-button > .mat-icon {
  margin-right: var(--%NS%mat-button-protected-icon-spacing, 8px);
  margin-left: var(--%NS%mat-button-protected-icon-offset, -8px);
}
[dir=rtl] .mat-mdc-raised-button > .mat-icon {
  margin-right: var(--%NS%mat-button-protected-icon-offset, -8px);
  margin-left: var(--%NS%mat-button-protected-icon-spacing, 8px);
}
.mat-mdc-raised-button .mdc-button__label + .mat-icon {
  margin-right: var(--%NS%mat-button-protected-icon-offset, -8px);
  margin-left: var(--%NS%mat-button-protected-icon-spacing, 8px);
}
[dir=rtl] .mat-mdc-raised-button .mdc-button__label + .mat-icon {
  margin-right: var(--%NS%mat-button-protected-icon-spacing, 8px);
  margin-left: var(--%NS%mat-button-protected-icon-offset, -8px);
}
.mat-mdc-raised-button .mat-ripple-element {
  background-color: var(--%NS%mat-button-protected-ripple-color, color-mix(in srgb, var(--%NS%mat-sys-primary) calc(var(--%NS%mat-sys-pressed-state-layer-opacity) * 100%), transparent));
}
.mat-mdc-raised-button .mat-mdc-button-persistent-ripple::before {
  background-color: var(--%NS%mat-button-protected-state-layer-color, var(--%NS%mat-sys-primary));
}
.mat-mdc-raised-button.mat-mdc-button-disabled .mat-mdc-button-persistent-ripple::before {
  background-color: var(--%NS%mat-button-protected-disabled-state-layer-color, var(--%NS%mat-sys-on-surface-variant));
}
.mat-mdc-raised-button:hover > .mat-mdc-button-persistent-ripple::before {
  opacity: var(--%NS%mat-button-protected-hover-state-layer-opacity, var(--%NS%mat-sys-hover-state-layer-opacity));
}
.mat-mdc-raised-button.cdk-program-focused > .mat-mdc-button-persistent-ripple::before, .mat-mdc-raised-button.cdk-keyboard-focused > .mat-mdc-button-persistent-ripple::before, .mat-mdc-raised-button.mat-mdc-button-disabled-interactive:focus > .mat-mdc-button-persistent-ripple::before {
  opacity: var(--%NS%mat-button-protected-focus-state-layer-opacity, var(--%NS%mat-sys-focus-state-layer-opacity));
}
.mat-mdc-raised-button:active > .mat-mdc-button-persistent-ripple::before {
  opacity: var(--%NS%mat-button-protected-pressed-state-layer-opacity, var(--%NS%mat-sys-pressed-state-layer-opacity));
}
.mat-mdc-raised-button .mat-mdc-button-touch-target {
  position: absolute;
  top: 50%;
  height: var(--%NS%mat-button-protected-touch-target-size, 48px);
  display: var(--%NS%mat-button-protected-touch-target-display, block);
  left: 0;
  right: 0;
  transform: translateY(-50%);
}
.mat-mdc-raised-button:not(:disabled) {
  color: var(--%NS%mat-button-protected-label-text-color, var(--%NS%mat-sys-primary));
  background-color: var(--%NS%mat-button-protected-container-color, var(--%NS%mat-sys-surface));
}
.mat-mdc-raised-button, .mat-mdc-raised-button .mdc-button__ripple {
  border-radius: var(--%NS%mat-button-protected-container-shape, var(--%NS%mat-sys-corner-full));
}
@media (hover: hover) {
  .mat-mdc-raised-button:hover {
    box-shadow: var(--%NS%mat-button-protected-hover-container-elevation-shadow, var(--%NS%mat-sys-level2));
  }
}
.mat-mdc-raised-button:focus {
  box-shadow: var(--%NS%mat-button-protected-focus-container-elevation-shadow, var(--%NS%mat-sys-level1));
}
.mat-mdc-raised-button:active, .mat-mdc-raised-button:focus:active {
  box-shadow: var(--%NS%mat-button-protected-pressed-container-elevation-shadow, var(--%NS%mat-sys-level1));
}
.mat-mdc-raised-button[disabled], .mat-mdc-raised-button.mat-mdc-button-disabled {
  cursor: default;
  pointer-events: none;
  color: var(--%NS%mat-button-protected-disabled-label-text-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 38%, transparent));
  background-color: var(--%NS%mat-button-protected-disabled-container-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 12%, transparent));
}
.mat-mdc-raised-button[disabled].mat-mdc-button-disabled, .mat-mdc-raised-button.mat-mdc-button-disabled.mat-mdc-button-disabled {
  box-shadow: var(--%NS%mat-button-protected-disabled-container-elevation-shadow, var(--%NS%mat-sys-level0));
}
.mat-mdc-raised-button.mat-mdc-button-disabled-interactive {
  pointer-events: auto;
}

.mat-mdc-outlined-button {
  border-style: solid;
  transition: border 280ms cubic-bezier(0.4, 0, 0.2, 1);
  height: var(--%NS%mat-button-outlined-container-height, 40px);
  font-family: var(--%NS%mat-button-outlined-label-text-font, var(--%NS%mat-sys-label-large-font));
  font-size: var(--%NS%mat-button-outlined-label-text-size, var(--%NS%mat-sys-label-large-size));
  letter-spacing: var(--%NS%mat-button-outlined-label-text-tracking, var(--%NS%mat-sys-label-large-tracking));
  text-transform: var(--%NS%mat-button-outlined-label-text-transform);
  font-weight: var(--%NS%mat-button-outlined-label-text-weight, var(--%NS%mat-sys-label-large-weight));
  border-radius: var(--%NS%mat-button-outlined-container-shape, var(--%NS%mat-sys-corner-full));
  border-width: var(--%NS%mat-button-outlined-outline-width, 1px);
  padding: 0 var(--%NS%mat-button-outlined-horizontal-padding, 24px);
}
.mat-mdc-outlined-button > .mat-icon {
  margin-right: var(--%NS%mat-button-outlined-icon-spacing, 8px);
  margin-left: var(--%NS%mat-button-outlined-icon-offset, -8px);
}
[dir=rtl] .mat-mdc-outlined-button > .mat-icon {
  margin-right: var(--%NS%mat-button-outlined-icon-offset, -8px);
  margin-left: var(--%NS%mat-button-outlined-icon-spacing, 8px);
}
.mat-mdc-outlined-button .mdc-button__label + .mat-icon {
  margin-right: var(--%NS%mat-button-outlined-icon-offset, -8px);
  margin-left: var(--%NS%mat-button-outlined-icon-spacing, 8px);
}
[dir=rtl] .mat-mdc-outlined-button .mdc-button__label + .mat-icon {
  margin-right: var(--%NS%mat-button-outlined-icon-spacing, 8px);
  margin-left: var(--%NS%mat-button-outlined-icon-offset, -8px);
}
.mat-mdc-outlined-button .mat-ripple-element {
  background-color: var(--%NS%mat-button-outlined-ripple-color, color-mix(in srgb, var(--%NS%mat-sys-primary) calc(var(--%NS%mat-sys-pressed-state-layer-opacity) * 100%), transparent));
}
.mat-mdc-outlined-button .mat-mdc-button-persistent-ripple::before {
  background-color: var(--%NS%mat-button-outlined-state-layer-color, var(--%NS%mat-sys-primary));
}
.mat-mdc-outlined-button.mat-mdc-button-disabled .mat-mdc-button-persistent-ripple::before {
  background-color: var(--%NS%mat-button-outlined-disabled-state-layer-color, var(--%NS%mat-sys-on-surface-variant));
}
.mat-mdc-outlined-button:hover > .mat-mdc-button-persistent-ripple::before {
  opacity: var(--%NS%mat-button-outlined-hover-state-layer-opacity, var(--%NS%mat-sys-hover-state-layer-opacity));
}
.mat-mdc-outlined-button.cdk-program-focused > .mat-mdc-button-persistent-ripple::before, .mat-mdc-outlined-button.cdk-keyboard-focused > .mat-mdc-button-persistent-ripple::before, .mat-mdc-outlined-button.mat-mdc-button-disabled-interactive:focus > .mat-mdc-button-persistent-ripple::before {
  opacity: var(--%NS%mat-button-outlined-focus-state-layer-opacity, var(--%NS%mat-sys-focus-state-layer-opacity));
}
.mat-mdc-outlined-button:active > .mat-mdc-button-persistent-ripple::before {
  opacity: var(--%NS%mat-button-outlined-pressed-state-layer-opacity, var(--%NS%mat-sys-pressed-state-layer-opacity));
}
.mat-mdc-outlined-button .mat-mdc-button-touch-target {
  position: absolute;
  top: 50%;
  height: var(--%NS%mat-button-outlined-touch-target-size, 48px);
  display: var(--%NS%mat-button-outlined-touch-target-display, block);
  left: 0;
  right: 0;
  transform: translateY(-50%);
}
.mat-mdc-outlined-button:not(:disabled) {
  color: var(--%NS%mat-button-outlined-label-text-color, var(--%NS%mat-sys-primary));
  border-color: var(--%NS%mat-button-outlined-outline-color, var(--%NS%mat-sys-outline));
}
.mat-mdc-outlined-button[disabled], .mat-mdc-outlined-button.mat-mdc-button-disabled {
  cursor: default;
  pointer-events: none;
  color: var(--%NS%mat-button-outlined-disabled-label-text-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 38%, transparent));
  border-color: var(--%NS%mat-button-outlined-disabled-outline-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 12%, transparent));
}
.mat-mdc-outlined-button.mat-mdc-button-disabled-interactive {
  pointer-events: auto;
}

.mat-tonal-button {
  transition: box-shadow 280ms cubic-bezier(0.4, 0, 0.2, 1);
  height: var(--%NS%mat-button-tonal-container-height, 40px);
  font-family: var(--%NS%mat-button-tonal-label-text-font, var(--%NS%mat-sys-label-large-font));
  font-size: var(--%NS%mat-button-tonal-label-text-size, var(--%NS%mat-sys-label-large-size));
  letter-spacing: var(--%NS%mat-button-tonal-label-text-tracking, var(--%NS%mat-sys-label-large-tracking));
  text-transform: var(--%NS%mat-button-tonal-label-text-transform);
  font-weight: var(--%NS%mat-button-tonal-label-text-weight, var(--%NS%mat-sys-label-large-weight));
  padding: 0 var(--%NS%mat-button-tonal-horizontal-padding, 24px);
}
.mat-tonal-button:not(:disabled) {
  color: var(--%NS%mat-button-tonal-label-text-color, var(--%NS%mat-sys-on-secondary-container));
  background-color: var(--%NS%mat-button-tonal-container-color, var(--%NS%mat-sys-secondary-container));
}
.mat-tonal-button, .mat-tonal-button .mdc-button__ripple {
  border-radius: var(--%NS%mat-button-tonal-container-shape, var(--%NS%mat-sys-corner-full));
}
.mat-tonal-button[disabled], .mat-tonal-button.mat-mdc-button-disabled {
  cursor: default;
  pointer-events: none;
  color: var(--%NS%mat-button-tonal-disabled-label-text-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 38%, transparent));
  background-color: var(--%NS%mat-button-tonal-disabled-container-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 12%, transparent));
}
.mat-tonal-button.mat-mdc-button-disabled-interactive {
  pointer-events: auto;
}
.mat-tonal-button > .mat-icon {
  margin-right: var(--%NS%mat-button-tonal-icon-spacing, 8px);
  margin-left: var(--%NS%mat-button-tonal-icon-offset, -8px);
}
[dir=rtl] .mat-tonal-button > .mat-icon {
  margin-right: var(--%NS%mat-button-tonal-icon-offset, -8px);
  margin-left: var(--%NS%mat-button-tonal-icon-spacing, 8px);
}
.mat-tonal-button .mdc-button__label + .mat-icon {
  margin-right: var(--%NS%mat-button-tonal-icon-offset, -8px);
  margin-left: var(--%NS%mat-button-tonal-icon-spacing, 8px);
}
[dir=rtl] .mat-tonal-button .mdc-button__label + .mat-icon {
  margin-right: var(--%NS%mat-button-tonal-icon-spacing, 8px);
  margin-left: var(--%NS%mat-button-tonal-icon-offset, -8px);
}
.mat-tonal-button .mat-ripple-element {
  background-color: var(--%NS%mat-button-tonal-ripple-color, color-mix(in srgb, var(--%NS%mat-sys-on-secondary-container) calc(var(--%NS%mat-sys-pressed-state-layer-opacity) * 100%), transparent));
}
.mat-tonal-button .mat-mdc-button-persistent-ripple::before {
  background-color: var(--%NS%mat-button-tonal-state-layer-color, var(--%NS%mat-sys-on-secondary-container));
}
.mat-tonal-button.mat-mdc-button-disabled .mat-mdc-button-persistent-ripple::before {
  background-color: var(--%NS%mat-button-tonal-disabled-state-layer-color, var(--%NS%mat-sys-on-surface-variant));
}
.mat-tonal-button:hover > .mat-mdc-button-persistent-ripple::before {
  opacity: var(--%NS%mat-button-tonal-hover-state-layer-opacity, var(--%NS%mat-sys-hover-state-layer-opacity));
}
.mat-tonal-button.cdk-program-focused > .mat-mdc-button-persistent-ripple::before, .mat-tonal-button.cdk-keyboard-focused > .mat-mdc-button-persistent-ripple::before, .mat-tonal-button.mat-mdc-button-disabled-interactive:focus > .mat-mdc-button-persistent-ripple::before {
  opacity: var(--%NS%mat-button-tonal-focus-state-layer-opacity, var(--%NS%mat-sys-focus-state-layer-opacity));
}
.mat-tonal-button:active > .mat-mdc-button-persistent-ripple::before {
  opacity: var(--%NS%mat-button-tonal-pressed-state-layer-opacity, var(--%NS%mat-sys-pressed-state-layer-opacity));
}
.mat-tonal-button .mat-mdc-button-touch-target {
  position: absolute;
  top: 50%;
  height: var(--%NS%mat-button-tonal-touch-target-size, 48px);
  display: var(--%NS%mat-button-tonal-touch-target-display, block);
  left: 0;
  right: 0;
  transform: translateY(-50%);
}

.mat-mdc-button,
.mat-mdc-unelevated-button,
.mat-mdc-raised-button,
.mat-mdc-outlined-button,
.mat-tonal-button {
  -webkit-tap-highlight-color: transparent;
}
.mat-mdc-button .mat-mdc-button-ripple,
.mat-mdc-button .mat-mdc-button-persistent-ripple,
.mat-mdc-button .mat-mdc-button-persistent-ripple::before,
.mat-mdc-unelevated-button .mat-mdc-button-ripple,
.mat-mdc-unelevated-button .mat-mdc-button-persistent-ripple,
.mat-mdc-unelevated-button .mat-mdc-button-persistent-ripple::before,
.mat-mdc-raised-button .mat-mdc-button-ripple,
.mat-mdc-raised-button .mat-mdc-button-persistent-ripple,
.mat-mdc-raised-button .mat-mdc-button-persistent-ripple::before,
.mat-mdc-outlined-button .mat-mdc-button-ripple,
.mat-mdc-outlined-button .mat-mdc-button-persistent-ripple,
.mat-mdc-outlined-button .mat-mdc-button-persistent-ripple::before,
.mat-tonal-button .mat-mdc-button-ripple,
.mat-tonal-button .mat-mdc-button-persistent-ripple,
.mat-tonal-button .mat-mdc-button-persistent-ripple::before {
  top: 0;
  left: 0;
  right: 0;
  bottom: 0;
  position: absolute;
  pointer-events: none;
  border-radius: inherit;
}
.mat-mdc-button .mat-mdc-button-ripple,
.mat-mdc-unelevated-button .mat-mdc-button-ripple,
.mat-mdc-raised-button .mat-mdc-button-ripple,
.mat-mdc-outlined-button .mat-mdc-button-ripple,
.mat-tonal-button .mat-mdc-button-ripple {
  overflow: hidden;
}
.mat-mdc-button .mat-mdc-button-persistent-ripple::before,
.mat-mdc-unelevated-button .mat-mdc-button-persistent-ripple::before,
.mat-mdc-raised-button .mat-mdc-button-persistent-ripple::before,
.mat-mdc-outlined-button .mat-mdc-button-persistent-ripple::before,
.mat-tonal-button .mat-mdc-button-persistent-ripple::before {
  content: "";
  opacity: 0;
}
.mat-mdc-button .mdc-button__label,
.mat-mdc-button .mat-icon,
.mat-mdc-unelevated-button .mdc-button__label,
.mat-mdc-unelevated-button .mat-icon,
.mat-mdc-raised-button .mdc-button__label,
.mat-mdc-raised-button .mat-icon,
.mat-mdc-outlined-button .mdc-button__label,
.mat-mdc-outlined-button .mat-icon,
.mat-tonal-button .mdc-button__label,
.mat-tonal-button .mat-icon {
  z-index: 1;
  position: relative;
}
.mat-mdc-button .mat-focus-indicator,
.mat-mdc-unelevated-button .mat-focus-indicator,
.mat-mdc-raised-button .mat-focus-indicator,
.mat-mdc-outlined-button .mat-focus-indicator,
.mat-tonal-button .mat-focus-indicator {
  top: 0;
  left: 0;
  right: 0;
  bottom: 0;
  position: absolute;
  border-radius: inherit;
}
.mat-mdc-button:focus-visible > .mat-focus-indicator::before,
.mat-mdc-unelevated-button:focus-visible > .mat-focus-indicator::before,
.mat-mdc-raised-button:focus-visible > .mat-focus-indicator::before,
.mat-mdc-outlined-button:focus-visible > .mat-focus-indicator::before,
.mat-tonal-button:focus-visible > .mat-focus-indicator::before {
  content: "";
  border-radius: inherit;
}
.mat-mdc-button._mat-animation-noopable,
.mat-mdc-unelevated-button._mat-animation-noopable,
.mat-mdc-raised-button._mat-animation-noopable,
.mat-mdc-outlined-button._mat-animation-noopable,
.mat-tonal-button._mat-animation-noopable {
  transition: none !important;
  animation: none !important;
}
.mat-mdc-button > .mat-icon,
.mat-mdc-unelevated-button > .mat-icon,
.mat-mdc-raised-button > .mat-icon,
.mat-mdc-outlined-button > .mat-icon,
.mat-tonal-button > .mat-icon {
  display: inline-block;
  position: relative;
  vertical-align: top;
  font-size: 1.125rem;
  height: 1.125rem;
  width: 1.125rem;
}

.mat-mdc-outlined-button .mat-mdc-button-ripple,
.mat-mdc-outlined-button .mdc-button__ripple {
  top: -1px;
  left: -1px;
  bottom: -1px;
  right: -1px;
}

.mat-mdc-unelevated-button .mat-focus-indicator::before,
.mat-tonal-button .mat-focus-indicator::before,
.mat-mdc-raised-button .mat-focus-indicator::before {
  margin: calc(calc(var(--%NS%mat-focus-indicator-border-width, 3px) + 2px) * -1);
}

.mat-mdc-outlined-button .mat-focus-indicator::before {
  margin: calc(calc(var(--%NS%mat-focus-indicator-border-width, 3px) + 3px) * -1);
}

.mat-mdc-button-progress-indicator-container {
  position: absolute;
  inset-inline-start: 0;
  inset-block-start: 0;
  display: flex;
  align-items: center;
  justify-content: center;
  width: 100%;
  height: 100%;
  box-sizing: border-box;
}

.mat-mdc-button-progress-indicator-shown mat-icon,
.mat-mdc-button-progress-indicator-shown [matButtonIcon],
.mat-mdc-button-progress-indicator-shown .mdc-button__label {
  visibility: hidden;
}
`,`@media (forced-colors: active) {
  .mat-mdc-button:not(.mdc-button--outlined),
  .mat-mdc-unelevated-button:not(.mdc-button--outlined),
  .mat-mdc-raised-button:not(.mdc-button--outlined),
  .mat-mdc-outlined-button:not(.mdc-button--outlined),
  .mat-mdc-button-base.mat-tonal-button,
  .mat-mdc-icon-button.mat-mdc-icon-button,
  .mat-mdc-outlined-button .mdc-button__ripple {
    outline: solid 1px;
  }
}
`],encapsulation:2})})()}return t})();function gF(t){return t.hasAttribute("mat-raised-button")?"elevated":t.hasAttribute("mat-stroked-button")?"outlined":t.hasAttribute("mat-flat-button")?"filled":t.hasAttribute("mat-button")?"text":null}var sr=(()=>{class t{static \u0275fac=function(r){return new(r||t)};static \u0275mod=j({type:t});static \u0275inj=L({imports:[Ma,xe]})}return t})();var ff=class t{static \u0275fac=function(e){return new(e||t)};static \u0275cmp=k({type:t,selectors:[["app-hello-world"]],decls:7,vars:0,consts:[[1,"container","mt-5","text-center"],["mat-raised-button","","color","primary"]],template:function(e,r){e&1&&(b(0,"div",0)(1,"h2"),x(2,"Tervehdys!"),h(),b(3,"p"),x(4,"Angular Material -painike alla:"),h(),b(5,"button",1),x(6,"Hei maailma!"),h()())},dependencies:[sr,ar],encapsulation:2})};var mf=class t{static \u0275fac=function(e){return new(e||t)};static \u0275cmp=k({type:t,selectors:[["app-page-not-found"]],decls:7,vars:0,consts:[[1,"container","mt-5","text-center"],[1,"display-1","text-danger"],[1,"lead"]],template:function(e,r){e&1&&(We(0,"div",0)(1,"h1",1),x(2,"404"),Ke(),We(3,"h2"),x(4,"Page Not Found"),Ke(),We(5,"p",2),x(6,"Etsim\xE4\xE4si sivua ei l\xF6ytynyt."),Ke()())},encapsulation:2})};var pf=class{tracker;columnIndex=0;rowIndex=0;get rowCount(){return this.rowIndex+1}get rowspan(){let n=Math.max(...this.tracker);return n>1?this.rowCount+n-1:this.rowCount}positions;update(n,e){this.columnIndex=0,this.rowIndex=0,this.tracker=new Array(n),this.tracker.fill(0,0,this.tracker.length),this.positions=e.map(r=>this._trackTile(r))}_trackTile(n){let e=this._findMatchingGap(n.colspan);return this._markTilePosition(e,n),this.columnIndex=e+n.colspan,new Lb(this.rowIndex,e)}_findMatchingGap(n){if(n>this.tracker.length)throw Error(`mat-grid-list: tile with colspan ${n} is wider than grid with cols="${this.tracker.length}".`);let e=-1,r=-1;do{if(this.columnIndex+n>this.tracker.length){this._nextRow(),e=this.tracker.indexOf(0,this.columnIndex),r=this._findGapEndIndex(e);continue}if(e=this.tracker.indexOf(0,this.columnIndex),e==-1){this._nextRow(),e=this.tracker.indexOf(0,this.columnIndex),r=this._findGapEndIndex(e);continue}r=this._findGapEndIndex(e),this.columnIndex=e+1}while(r-e<n||r==0);return Math.max(e,0)}_nextRow(){this.columnIndex=0,this.rowIndex++;for(let n=0;n<this.tracker.length;n++)this.tracker[n]=Math.max(0,this.tracker[n]-1)}_findGapEndIndex(n){for(let e=n+1;e<this.tracker.length;e++)if(this.tracker[e]!=0)return e;return this.tracker.length}_markTilePosition(n,e){for(let r=0;r<e.colspan;r++)this.tracker[n+r]=e.rowspan}},Lb=class{row;col;constructor(n,e){this.row=n,this.col=e}};var Vb=(()=>{class t{static \u0275fac=function(r){return new(r||t)};static \u0275mod=j({type:t});static \u0275inj=L({imports:[xe]})}return t})();var BS=new v("MAT_GRID_LIST"),Hb=(()=>{class t{_element=f(V);_gridList=f(BS,{optional:!0});_rowspan=1;_colspan=1;get rowspan(){return this._rowspan}set rowspan(e){this._rowspan=Math.round(fo(e))}get colspan(){return this._colspan}set colspan(e){this._colspan=Math.round(fo(e))}_setStyle(e,r){this._element.nativeElement.style[e]=r}static \u0275fac=function(r){return new(r||t)};static \u0275cmp=(function(){return k({type:t,selectors:[["mat-grid-tile"]],hostAttrs:[1,"mat-grid-tile"],hostVars:2,hostBindings:function(i,o){i&2&&ve("rowspan",o.rowspan)("colspan",o.colspan)},inputs:{rowspan:"rowspan",colspan:"colspan"},exportAs:["matGridTile"],ngContentSelectors:["*"],decls:2,vars:0,consts:[[1,"mat-grid-tile-content"]],template:function(i,o){i&1&&(De(),We(0,"div",0),q(1),Ke())},styles:[`.mat-grid-list {
  display: block;
  position: relative;
}

.mat-grid-tile {
  display: block;
  position: absolute;
  overflow: hidden;
}
.mat-grid-tile .mat-grid-tile-header,
.mat-grid-tile .mat-grid-tile-footer {
  display: flex;
  align-items: center;
  height: 48px;
  color: #fff;
  background: rgba(0, 0, 0, 0.38);
  overflow: hidden;
  padding: 0 16px;
  position: absolute;
  left: 0;
  right: 0;
}
.mat-grid-tile .mat-grid-tile-header > *,
.mat-grid-tile .mat-grid-tile-footer > * {
  margin: 0;
  padding: 0;
  font-weight: normal;
  font-size: inherit;
}
.mat-grid-tile .mat-grid-tile-header.mat-2-line,
.mat-grid-tile .mat-grid-tile-footer.mat-2-line {
  height: 68px;
}
.mat-grid-tile .mat-grid-list-text {
  display: flex;
  flex-direction: column;
  flex: auto;
  box-sizing: border-box;
  overflow: hidden;
}
.mat-grid-tile .mat-grid-list-text > * {
  margin: 0;
  padding: 0;
  font-weight: normal;
  font-size: inherit;
}
.mat-grid-tile .mat-grid-list-text:empty {
  display: none;
}
.mat-grid-tile .mat-grid-tile-header {
  top: 0;
}
.mat-grid-tile .mat-grid-tile-footer {
  bottom: 0;
}
.mat-grid-tile .mat-grid-avatar {
  padding-right: 16px;
}
[dir=rtl] .mat-grid-tile .mat-grid-avatar {
  padding-right: 0;
  padding-left: 16px;
}
.mat-grid-tile .mat-grid-avatar:empty {
  display: none;
}

.mat-grid-tile-header {
  font-size: var(--%NS%mat-grid-list-tile-header-primary-text-size, var(--%NS%mat-sys-body-large));
}
.mat-grid-tile-header .mat-line {
  white-space: nowrap;
  overflow: hidden;
  text-overflow: ellipsis;
  display: block;
  box-sizing: border-box;
}
.mat-grid-tile-header .mat-line:nth-child(n+2) {
  font-size: var(--%NS%mat-grid-list-tile-header-secondary-text-size, var(--%NS%mat-sys-body-medium));
}

.mat-grid-tile-footer {
  font-size: var(--%NS%mat-grid-list-tile-footer-primary-text-size, var(--%NS%mat-sys-body-large));
}
.mat-grid-tile-footer .mat-line {
  white-space: nowrap;
  overflow: hidden;
  text-overflow: ellipsis;
  display: block;
  box-sizing: border-box;
}
.mat-grid-tile-footer .mat-line:nth-child(n+2) {
  font-size: var(--%NS%mat-grid-list-tile-footer-secondary-text-size, var(--%NS%mat-sys-body-medium));
}

.mat-grid-tile-content {
  top: 0;
  left: 0;
  right: 0;
  bottom: 0;
  position: absolute;
  display: flex;
  align-items: center;
  justify-content: center;
  height: 100%;
  padding: 0;
  margin: 0;
}
`],encapsulation:2})})()}return t})();var bF=/^-?\d+((\.\d+)?[A-Za-z%$]?)+$/,jl=class{_gutterSize;_rows=0;_rowspan=0;_cols;_direction;init(n,e,r,i){this._gutterSize=US(n),this._rows=e.rowCount,this._rowspan=e.rowspan,this._cols=r,this._direction=i}getBaseTileSize(n,e){return`(${n}% - (${this._gutterSize} * ${e}))`}getTilePosition(n,e){return e===0?"0":bo(`(${n} + ${this._gutterSize}) * ${e}`)}getTileSize(n,e){return`(${n} * ${e}) + (${e-1} * ${this._gutterSize})`}setStyle(n,e,r){let i=100/this._cols,o=(this._cols-1)/this._cols;this.setColStyles(n,r,i,o),this.setRowStyles(n,e,i,o)}setColStyles(n,e,r,i){let o=this.getBaseTileSize(r,i),a=this._direction==="rtl"?"right":"left";n._setStyle(a,this.getTilePosition(o,e)),n._setStyle("width",bo(this.getTileSize(o,n.colspan)))}getGutterSpan(){return`${this._gutterSize} * (${this._rowspan} - 1)`}getTileSpan(n){return`${this._rowspan} * ${this.getTileSize(n,1)}`}getComputedHeight(){return null}},jb=class extends jl{fixedRowHeight;constructor(n){super(),this.fixedRowHeight=n}init(n,e,r,i){super.init(n,e,r,i),this.fixedRowHeight=US(this.fixedRowHeight),bF.test(this.fixedRowHeight)}setRowStyles(n,e){n._setStyle("top",this.getTilePosition(this.fixedRowHeight,e)),n._setStyle("height",bo(this.getTileSize(this.fixedRowHeight,n.rowspan)))}getComputedHeight(){return["height",bo(`${this.getTileSpan(this.fixedRowHeight)} + ${this.getGutterSpan()}`)]}reset(n){n._setListStyle(["height",null]),n._tiles&&n._tiles.forEach(e=>{e._setStyle("top",null),e._setStyle("height",null)})}},Bb=class extends jl{rowHeightRatio;baseTileHeight;constructor(n){super(),this._parseRatio(n)}setRowStyles(n,e,r,i){let o=r/this.rowHeightRatio;this.baseTileHeight=this.getBaseTileSize(o,i),n._setStyle("marginTop",this.getTilePosition(this.baseTileHeight,e)),n._setStyle("paddingTop",bo(this.getTileSize(this.baseTileHeight,n.rowspan)))}getComputedHeight(){return["paddingBottom",bo(`${this.getTileSpan(this.baseTileHeight)} + ${this.getGutterSpan()}`)]}reset(n){n._setListStyle(["paddingBottom",null]),n._tiles.forEach(e=>{e._setStyle("marginTop",null),e._setStyle("paddingTop",null)})}_parseRatio(n){let e=n.split(":");e.length,this.rowHeightRatio=parseFloat(e[0])/parseFloat(e[1])}},Ub=class extends jl{setRowStyles(n,e){let r=100/this._rowspan,i=(this._rows-1)/this._rows,o=this.getBaseTileSize(r,i);n._setStyle("top",this.getTilePosition(o,e)),n._setStyle("height",bo(this.getTileSize(o,n.rowspan)))}reset(n){n._tiles&&n._tiles.forEach(e=>{e._setStyle("top",null),e._setStyle("height",null)})}};function bo(t){return`calc(${t})`}function US(t){return t.match(/([A-Za-z%]+)$/)?t:`${t}px`}var vF="fit",HS=(()=>{class t{_element=f(V);_dir=f(kn,{optional:!0});_cols;_tileCoordinator;_rowHeight;_gutter="1px";_tileStyler;_tiles;get cols(){return this._cols}set cols(e){this._cols=Math.max(1,Math.round(fo(e)))}get gutterSize(){return this._gutter}set gutterSize(e){this._gutter=`${e??""}`}get rowHeight(){return this._rowHeight}set rowHeight(e){let r=`${e??""}`;r!==this._rowHeight&&(this._rowHeight=r,this._setTileStyler(this._rowHeight))}ngOnInit(){this._checkCols(),this._checkRowHeight()}ngAfterContentChecked(){this._layoutTiles()}_checkCols(){this.cols}_checkRowHeight(){this._rowHeight||this._setTileStyler("1:1")}_setTileStyler(e){this._tileStyler&&this._tileStyler.reset(this),e===vF?this._tileStyler=new Ub:e&&e.indexOf(":")>-1?this._tileStyler=new Bb(e):this._tileStyler=new jb(e)}_layoutTiles(){this._tileCoordinator||(this._tileCoordinator=new pf);let e=this._tileCoordinator,r=this._tiles.filter(o=>!o._gridList||o._gridList===this),i=this._dir?this._dir.value:"ltr";this._tileCoordinator.update(this.cols,r),this._tileStyler.init(this.gutterSize,e,this.cols,i),r.forEach((o,a)=>{let s=e.positions[a];this._tileStyler.setStyle(o,s.row,s.col)}),this._setListStyle(this._tileStyler.getComputedHeight())}_setListStyle(e){e&&(this._element.nativeElement.style[e[0]]=e[1])}static \u0275fac=function(r){return new(r||t)};static \u0275cmp=(function(){let e=["*"];return k({type:t,selectors:[["mat-grid-list"]],contentQueries:function(i,o,a){if(i&1&&Et(a,Hb,5),i&2){let s;J(s=ee())&&(o._tiles=s)}},hostAttrs:[1,"mat-grid-list"],hostVars:1,hostBindings:function(i,o){i&2&&ve("cols",o.cols)},inputs:{cols:"cols",gutterSize:"gutterSize",rowHeight:"rowHeight"},exportAs:["matGridList"],features:[_e([{provide:BS,useExisting:t}])],ngContentSelectors:e,decls:2,vars:0,template:function(i,o){i&1&&(De(),We(0,"div"),q(1),Ke())},styles:[`.mat-grid-list {
  display: block;
  position: relative;
}

.mat-grid-tile {
  display: block;
  position: absolute;
  overflow: hidden;
}
.mat-grid-tile .mat-grid-tile-header,
.mat-grid-tile .mat-grid-tile-footer {
  display: flex;
  align-items: center;
  height: 48px;
  color: #fff;
  background: rgba(0, 0, 0, 0.38);
  overflow: hidden;
  padding: 0 16px;
  position: absolute;
  left: 0;
  right: 0;
}
.mat-grid-tile .mat-grid-tile-header > *,
.mat-grid-tile .mat-grid-tile-footer > * {
  margin: 0;
  padding: 0;
  font-weight: normal;
  font-size: inherit;
}
.mat-grid-tile .mat-grid-tile-header.mat-2-line,
.mat-grid-tile .mat-grid-tile-footer.mat-2-line {
  height: 68px;
}
.mat-grid-tile .mat-grid-list-text {
  display: flex;
  flex-direction: column;
  flex: auto;
  box-sizing: border-box;
  overflow: hidden;
}
.mat-grid-tile .mat-grid-list-text > * {
  margin: 0;
  padding: 0;
  font-weight: normal;
  font-size: inherit;
}
.mat-grid-tile .mat-grid-list-text:empty {
  display: none;
}
.mat-grid-tile .mat-grid-tile-header {
  top: 0;
}
.mat-grid-tile .mat-grid-tile-footer {
  bottom: 0;
}
.mat-grid-tile .mat-grid-avatar {
  padding-right: 16px;
}
[dir=rtl] .mat-grid-tile .mat-grid-avatar {
  padding-right: 0;
  padding-left: 16px;
}
.mat-grid-tile .mat-grid-avatar:empty {
  display: none;
}

.mat-grid-tile-header {
  font-size: var(--%NS%mat-grid-list-tile-header-primary-text-size, var(--%NS%mat-sys-body-large));
}
.mat-grid-tile-header .mat-line {
  white-space: nowrap;
  overflow: hidden;
  text-overflow: ellipsis;
  display: block;
  box-sizing: border-box;
}
.mat-grid-tile-header .mat-line:nth-child(n+2) {
  font-size: var(--%NS%mat-grid-list-tile-header-secondary-text-size, var(--%NS%mat-sys-body-medium));
}

.mat-grid-tile-footer {
  font-size: var(--%NS%mat-grid-list-tile-footer-primary-text-size, var(--%NS%mat-sys-body-large));
}
.mat-grid-tile-footer .mat-line {
  white-space: nowrap;
  overflow: hidden;
  text-overflow: ellipsis;
  display: block;
  box-sizing: border-box;
}
.mat-grid-tile-footer .mat-line:nth-child(n+2) {
  font-size: var(--%NS%mat-grid-list-tile-footer-secondary-text-size, var(--%NS%mat-sys-body-medium));
}

.mat-grid-tile-content {
  top: 0;
  left: 0;
  right: 0;
  bottom: 0;
  position: absolute;
  display: flex;
  align-items: center;
  justify-content: center;
  height: 100%;
  padding: 0;
  margin: 0;
}
`],encapsulation:2})})()}return t})(),zS=(()=>{class t{static \u0275fac=function(r){return new(r||t)};static \u0275mod=j({type:t});static \u0275inj=L({imports:[Vb,xe,Vb]})}return t})();var _F=new v("MAT_CARD_CONFIG"),ui=(()=>{class t{appearance;constructor(){let e=f(_F,{optional:!0});this.appearance=e?.appearance||"raised"}static \u0275fac=function(r){return new(r||t)};static \u0275cmp=(function(){return k({type:t,selectors:[["mat-card"]],hostAttrs:[1,"mat-mdc-card","mdc-card"],hostVars:8,hostBindings:function(i,o){i&2&&ie("mat-mdc-card-outlined",o.appearance==="outlined")("mdc-card--outlined",o.appearance==="outlined")("mat-mdc-card-filled",o.appearance==="filled")("mdc-card--filled",o.appearance==="filled")},inputs:{appearance:"appearance"},exportAs:["matCard"],ngContentSelectors:["*"],decls:1,vars:0,template:function(i,o){i&1&&(De(),q(0))},styles:[`.mat-mdc-card {
  display: flex;
  flex-direction: column;
  box-sizing: border-box;
  position: relative;
  border-style: solid;
  border-width: 0;
  background-color: var(--%NS%mat-card-elevated-container-color, var(--%NS%mat-sys-surface-container-low));
  border-color: var(--%NS%mat-card-elevated-container-color, var(--%NS%mat-sys-surface-container-low));
  border-radius: var(--%NS%mat-card-elevated-container-shape, var(--%NS%mat-sys-corner-medium));
  box-shadow: var(--%NS%mat-card-elevated-container-elevation, var(--%NS%mat-sys-level1));
}
.mat-mdc-card::after {
  position: absolute;
  top: 0;
  left: 0;
  width: 100%;
  height: 100%;
  border: solid 1px transparent;
  content: "";
  display: block;
  pointer-events: none;
  box-sizing: border-box;
  border-radius: var(--%NS%mat-card-elevated-container-shape, var(--%NS%mat-sys-corner-medium));
}

.mat-mdc-card-outlined {
  background-color: var(--%NS%mat-card-outlined-container-color, var(--%NS%mat-sys-surface));
  border-radius: var(--%NS%mat-card-outlined-container-shape, var(--%NS%mat-sys-corner-medium));
  border-width: var(--%NS%mat-card-outlined-outline-width, 1px);
  border-color: var(--%NS%mat-card-outlined-outline-color, var(--%NS%mat-sys-outline-variant));
  box-shadow: var(--%NS%mat-card-outlined-container-elevation, var(--%NS%mat-sys-level0));
}
.mat-mdc-card-outlined::after {
  border: none;
}

.mat-mdc-card-filled {
  background-color: var(--%NS%mat-card-filled-container-color, var(--%NS%mat-sys-surface-container-highest));
  border-radius: var(--%NS%mat-card-filled-container-shape, var(--%NS%mat-sys-corner-medium));
  box-shadow: var(--%NS%mat-card-filled-container-elevation, var(--%NS%mat-sys-level0));
}

.mdc-card__media {
  position: relative;
  box-sizing: border-box;
  background-repeat: no-repeat;
  background-position: center;
  background-size: cover;
}
.mdc-card__media::before {
  display: block;
  content: "";
}
.mdc-card__media:first-child {
  border-top-left-radius: inherit;
  border-top-right-radius: inherit;
}
.mdc-card__media:last-child {
  border-bottom-left-radius: inherit;
  border-bottom-right-radius: inherit;
}

.mat-mdc-card-actions {
  display: flex;
  flex-direction: row;
  align-items: center;
  box-sizing: border-box;
  min-height: 52px;
  padding: 8px;
}

.mat-mdc-card-title {
  font-family: var(--%NS%mat-card-title-text-font, var(--%NS%mat-sys-title-large-font));
  line-height: var(--%NS%mat-card-title-text-line-height, var(--%NS%mat-sys-title-large-line-height));
  font-size: var(--%NS%mat-card-title-text-size, var(--%NS%mat-sys-title-large-size));
  letter-spacing: var(--%NS%mat-card-title-text-tracking, var(--%NS%mat-sys-title-large-tracking));
  font-weight: var(--%NS%mat-card-title-text-weight, var(--%NS%mat-sys-title-large-weight));
}

.mat-mdc-card-subtitle {
  color: var(--%NS%mat-card-subtitle-text-color, var(--%NS%mat-sys-on-surface));
  font-family: var(--%NS%mat-card-subtitle-text-font, var(--%NS%mat-sys-title-medium-font));
  line-height: var(--%NS%mat-card-subtitle-text-line-height, var(--%NS%mat-sys-title-medium-line-height));
  font-size: var(--%NS%mat-card-subtitle-text-size, var(--%NS%mat-sys-title-medium-size));
  letter-spacing: var(--%NS%mat-card-subtitle-text-tracking, var(--%NS%mat-sys-title-medium-tracking));
  font-weight: var(--%NS%mat-card-subtitle-text-weight, var(--%NS%mat-sys-title-medium-weight));
}

.mat-mdc-card-title,
.mat-mdc-card-subtitle {
  display: block;
  margin: 0;
}
.mat-mdc-card-avatar ~ .mat-mdc-card-header-text .mat-mdc-card-title,
.mat-mdc-card-avatar ~ .mat-mdc-card-header-text .mat-mdc-card-subtitle {
  padding: 16px 16px 0;
}

.mat-mdc-card-header {
  display: flex;
  padding: 16px 16px 0;
}

.mat-mdc-card-content {
  display: block;
  padding: 0 16px;
}
.mat-mdc-card-content:first-child {
  padding-top: 16px;
}
.mat-mdc-card-content:last-child {
  padding-bottom: 16px;
}

.mat-mdc-card-title-group {
  display: flex;
  justify-content: space-between;
  width: 100%;
}

.mat-mdc-card-avatar {
  height: 40px;
  width: 40px;
  border-radius: 50%;
  flex-shrink: 0;
  margin-bottom: 16px;
  object-fit: cover;
}
.mat-mdc-card-avatar ~ .mat-mdc-card-header-text .mat-mdc-card-subtitle,
.mat-mdc-card-avatar ~ .mat-mdc-card-header-text .mat-mdc-card-title {
  line-height: normal;
}

.mat-mdc-card-sm-image {
  width: 80px;
  height: 80px;
}

.mat-mdc-card-md-image {
  width: 112px;
  height: 112px;
}

.mat-mdc-card-lg-image {
  width: 152px;
  height: 152px;
}

.mat-mdc-card-xl-image {
  width: 240px;
  height: 240px;
}

.mat-mdc-card-subtitle ~ .mat-mdc-card-title,
.mat-mdc-card-title ~ .mat-mdc-card-subtitle,
.mat-mdc-card-header .mat-mdc-card-header-text .mat-mdc-card-title,
.mat-mdc-card-header .mat-mdc-card-header-text .mat-mdc-card-subtitle,
.mat-mdc-card-title-group .mat-mdc-card-title,
.mat-mdc-card-title-group .mat-mdc-card-subtitle {
  padding-top: 0;
}

.mat-mdc-card-content > :last-child:not(.mat-mdc-card-footer) {
  margin-bottom: 0;
}

.mat-mdc-card-actions-align-end {
  justify-content: flex-end;
}
`],encapsulation:2})})()}return t})(),fi=(()=>{class t{static \u0275fac=function(r){return new(r||t)};static \u0275dir=I({type:t,selectors:[["mat-card-title"],["","mat-card-title",""],["","matCardTitle",""]],hostAttrs:[1,"mat-mdc-card-title"]})}return t})();var mi=(()=>{class t{static \u0275fac=function(r){return new(r||t)};static \u0275dir=I({type:t,selectors:[["mat-card-content"]],hostAttrs:[1,"mat-mdc-card-content"]})}return t})();var pi=(()=>{class t{static \u0275fac=function(r){return new(r||t)};static \u0275cmp=(function(){let e=[[["","mat-card-avatar",""],["","matCardAvatar",""]],[["mat-card-title"],["mat-card-subtitle"],["","mat-card-title",""],["","mat-card-subtitle",""],["","matCardTitle",""],["","matCardSubtitle",""]],"*"];return k({type:t,selectors:[["mat-card-header"]],hostAttrs:[1,"mat-mdc-card-header"],ngContentSelectors:["[mat-card-avatar], [matCardAvatar]",`mat-card-title, mat-card-subtitle,
      [mat-card-title], [mat-card-subtitle],
      [matCardTitle], [matCardSubtitle]`,"*"],decls:4,vars:0,consts:[[1,"mat-mdc-card-header-text"]],template:function(o,a){o&1&&(De(e),q(0),We(1,"div",0),q(2,1),Ke(),q(3,2))},encapsulation:2})})()}return t})();var hi=(()=>{class t{static \u0275fac=function(r){return new(r||t)};static \u0275mod=j({type:t});static \u0275inj=L({imports:[xe]})}return t})();function xF(t,n){if(t&1){let e=qt();b(0,"mat-grid-tile")(1,"button",5),ge("click",function(){let i=qe(e).$implicit,o=z();return Ye(o.onButtonClick(i))}),x(2),h()()}if(t&2){let e=n.$implicit;_(),he("color",e==="="?"accent":e==="C"?"warn":"primary"),_(),Kt(" ",e," ")}}var gf=class _CalculatorComponent{displayValue="";buttons=["7","8","9","/","4","5","6","*","1","2","3","-","C","0","=","+"];operators=["+","-","*","/"];onButtonClick(val){if(val==="C"){this.displayValue="";return}if(val==="="){if(this.displayValue.length>0)try{let result=eval(this.displayValue);this.displayValue=String(result)}catch(t){this.displayValue="Virhe"}return}if(this.operators.includes(val)){if(this.displayValue.length===0)return;let t=this.displayValue.slice(-1);if(this.operators.includes(t)){this.displayValue=this.displayValue.slice(0,-1)+val;return}}this.displayValue==="Virhe"&&(this.displayValue=""),this.displayValue+=val}static \u0275fac=function t(n){return new(n||_CalculatorComponent)};static \u0275cmp=k({type:_CalculatorComponent,selectors:[["app-calculator"]],decls:11,vars:1,consts:[[1,"calculator-container"],[1,"calculator-card"],[1,"display-container"],["type","text","readonly","","placeholder","0",1,"calculator-display",3,"value"],["cols","4","rowHeight","60px","gutterSize","8px"],["mat-raised-button","",1,"calc-btn",3,"click","color"]],template:function t(n,e){n&1&&(b(0,"div",0)(1,"mat-card",1)(2,"mat-card-header")(3,"mat-card-title"),x(4,"Nelilaskin"),h()(),b(5,"mat-card-content")(6,"div",2),ye(7,"input",3),h(),b(8,"mat-grid-list",4),er(9,xF,3,2,"mat-grid-tile",null,$s),h()()()()),n&2&&(_(7),he("value",e.displayValue),_(2),tr(e.buttons))},dependencies:[Jt,zS,HS,Hb,sr,ar,hi,ui,mi,pi,fi],styles:[".calculator-container[_ngcontent-%COMP%]{display:flex;justify-content:center;align-items:center;margin-top:40px}.calculator-card[_ngcontent-%COMP%]{width:320px;padding:16px}.display-container[_ngcontent-%COMP%]{margin-bottom:20px;margin-top:10px}.calculator-display[_ngcontent-%COMP%]{width:100%;height:50px;font-size:1.8rem;text-align:right;padding:5px 12px;box-sizing:border-box;border:1px solid #ccc;border-radius:4px;background-color:#f8f9fa;font-weight:700}.calc-btn[_ngcontent-%COMP%]{width:100%;height:100%;font-size:1.2rem}"]})};var QS=(()=>{class t{_renderer;_elementRef;onChange=e=>{};onTouched=()=>{};constructor(e,r){this._renderer=e,this._elementRef=r}setProperty(e,r){this._renderer.setProperty(this._elementRef.nativeElement,e,r)}registerOnTouched(e){this.onTouched=e}registerOnChange(e){this.onChange=e}setDisabledState(e){this.setProperty("disabled",e)}static \u0275fac=function(r){return new(r||t)(R(Te),R(V))};static \u0275dir=I({type:t})}return t})(),CF=(()=>{class t extends QS{static \u0275fac=(()=>{let e;return function(i){return(e||(e=Gt(t)))(i||t)}})();static \u0275dir=I({type:t,features:[Be]})}return t})(),yo=new v("");var wF={provide:yo,useExisting:at(()=>bi),multi:!0};function SF(){let t=En()?En().getUserAgent():"";return/android (\d+)/.test(t.toLowerCase())}var EF=new v(""),bi=(()=>{class t extends QS{_compositionMode;_composing=!1;constructor(e,r,i){super(e,r),this._compositionMode=i,this._compositionMode==null&&(this._compositionMode=!SF())}writeValue(e){let r=e??"";this.setProperty("value",r)}_handleInput(e){(!this._compositionMode||this._compositionMode&&!this._composing)&&this.onChange(e)}_compositionStart(){this._composing=!0}_compositionEnd(e){this._composing=!1,this._compositionMode&&this.onChange(e)}static \u0275fac=function(r){return new(r||t)(R(Te),R(V),R(EF,8))};static \u0275dir=I({type:t,selectors:[["input","formControlName","",3,"type","checkbox",3,"ngNoCva",""],["textarea","formControlName","",3,"ngNoCva",""],["input","formControl","",3,"type","checkbox",3,"ngNoCva",""],["textarea","formControl","",3,"ngNoCva",""],["input","ngModel","",3,"type","checkbox",3,"ngNoCva",""],["textarea","ngModel","",3,"ngNoCva",""],["","ngDefaultControl",""]],hostBindings:function(r,i){r&1&&ge("input",function(a){return i._handleInput(a.target.value)})("blur",function(){return i.onTouched()})("compositionstart",function(){return i._compositionStart()})("compositionend",function(a){return i._compositionEnd(a.target.value)})},standalone:!1,features:[_e([wF]),Be]})}return t})();function Yb(t){return t==null||Kb(t)===0}function Kb(t){return t==null?null:Array.isArray(t)||typeof t=="string"?t.length:t instanceof Set?t.size:null}var lr=new v(""),Df=new v(""),DF=/^(?=.{1,254}$)(?=.{1,64}@)[a-zA-Z0-9!#$%&'*+/=?^_`{|}~-]+(?:\.[a-zA-Z0-9!#$%&'*+/=?^_`{|}~-]+)*@[a-zA-Z0-9](?:[a-zA-Z0-9-]{0,61}[a-zA-Z0-9])?(?:\.[a-zA-Z0-9](?:[a-zA-Z0-9-]{0,61}[a-zA-Z0-9])?)*$/,$e=class{static min(n){return IF(n)}static max(n){return MF(n)}static required(n){return JS(n)}static requiredTrue(n){return kF(n)}static email(n){return eE(n)}static minLength(n){return tE(n)}static maxLength(n){return NF(n)}static pattern(n){return nE(n)}static nullValidator(n){return vf()}static compose(n){return lE(n)}static composeAsync(n){return cE(n)}};function IF(t){return n=>{if(n.value==null||t==null)return null;let e=parseFloat(n.value);return!isNaN(e)&&e<t?{min:{min:t,actual:n.value}}:null}}function MF(t){return n=>{if(n.value==null||t==null)return null;let e=parseFloat(n.value);return!isNaN(e)&&e>t?{max:{max:t,actual:n.value}}:null}}function JS(t){return Yb(t.value)?{required:!0}:null}function kF(t){return t.value===!0?null:{required:!0}}function eE(t){return Yb(t.value)||DF.test(t.value)?null:{email:!0}}function tE(t){return n=>{let e=n.value?.length??Kb(n.value);return e===null||e===0?null:e<t?{minlength:{requiredLength:t,actualLength:e}}:null}}function NF(t){return n=>{let e=n.value?.length??Kb(n.value);return e!==null&&e>t?{maxlength:{requiredLength:t,actualLength:e}}:null}}function nE(t){if(!t)return vf;let n,e;return typeof t=="string"?(e="",t.charAt(0)!=="^"&&(e+="^"),e+=t,t.charAt(t.length-1)!=="$"&&(e+="$"),n=new RegExp(e)):(e=t.toString(),n=t),r=>{if(Yb(r.value))return null;let i=r.value;return n.test(i)?null:{pattern:{requiredPattern:e,actualValue:i}}}}function vf(t){return null}function rE(t){return t!=null}function iE(t){return Jn(t)?He(t):t}function oE(t){let n={};return t.forEach(e=>{n=e!=null?y(y({},n),e):n}),Object.keys(n).length===0?null:n}function aE(t,n){return n.map(e=>e(t))}function TF(t){return!t.validate}function sE(t){return t.map(n=>TF(n)?n:e=>n.validate(e))}function lE(t){if(!t)return null;let n=t.filter(rE);return n.length==0?null:function(e){return oE(aE(e,n))}}function Zb(t){return t!=null?lE(sE(t)):null}function cE(t){if(!t)return null;let n=t.filter(rE);return n.length==0?null:function(e){let r=aE(e,n).map(iE);return es(r).pipe(ce(oE))}}function Xb(t){return t!=null?cE(sE(t)):null}function $S(t,n){return t===null?[n]:Array.isArray(t)?[...t,n]:[t,n]}function dE(t){return t._rawValidators}function uE(t){return t._rawAsyncValidators}function zb(t){return t?Array.isArray(t)?t:[t]:[]}function yf(t,n){return Array.isArray(t)?t.includes(n):t===n}function WS(t,n){let e=zb(n);return zb(t).forEach(i=>{yf(e,i)||e.push(i)}),e}function GS(t,n){return zb(n).filter(e=>!yf(t,e))}var _f=class{get value(){return this.control?this.control.value:null}get valid(){return this.control?this.control.valid:null}get invalid(){return this.control?this.control.invalid:null}get pending(){return this.control?this.control.pending:null}get disabled(){return this.control?this.control.disabled:null}get enabled(){return this.control?this.control.enabled:null}get errors(){return this.control?this.control.errors:null}get pristine(){return this.control?this.control.pristine:null}get dirty(){return this.control?this.control.dirty:null}get touched(){return this.control?this.control.touched:null}get status(){return this.control?this.control.status:null}get untouched(){return this.control?this.control.untouched:null}get statusChanges(){return this.control?this.control.statusChanges:null}get valueChanges(){return this.control?this.control.valueChanges:null}get path(){return null}_composedValidatorFn;_composedAsyncValidatorFn;_rawValidators=[];_rawAsyncValidators=[];_setValidators(n){this._rawValidators=n||[],this._composedValidatorFn=Zb(this._rawValidators)}_setAsyncValidators(n){this._rawAsyncValidators=n||[],this._composedAsyncValidatorFn=Xb(this._rawAsyncValidators)}get validator(){return this._composedValidatorFn||null}get asyncValidator(){return this._composedAsyncValidatorFn||null}_onDestroyCallbacks=[];_registerOnDestroy(n){this._onDestroyCallbacks.push(n)}_invokeOnDestroyCallbacks(){this._onDestroyCallbacks.forEach(n=>n()),this._onDestroyCallbacks=[]}reset(n=void 0){this.control?.reset(n)}hasError(n,e){return this.control?this.control.hasError(n,e):!1}getError(n,e){return this.control?this.control.getError(n,e):null}},Vr=class extends _f{name;get formDirective(){return null}get path(){return null}};var Bl="VALID",bf="INVALID",ka="PENDING",Ul="DISABLED",gi=class{},xf=class extends gi{value;source;constructor(n,e){super(),this.value=n,this.source=e}},zl=class extends gi{pristine;source;constructor(n,e){super(),this.pristine=n,this.source=e}},$l=class extends gi{touched;source;constructor(n,e){super(),this.touched=n,this.source=e}},Na=class extends gi{status;source;constructor(n,e){super(),this.status=n,this.source=e}},Cf=class extends gi{source;constructor(n){super(),this.source=n}},vo=class extends gi{source;constructor(n){super(),this.source=n}};function Qb(t){return(If(t)?t.validators:t)||null}function AF(t){return Array.isArray(t)?Zb(t):t||null}function Jb(t,n){return(If(n)?n.asyncValidators:t)||null}function RF(t){return Array.isArray(t)?Xb(t):t||null}function If(t){return t!=null&&!Array.isArray(t)&&typeof t=="object"}function fE(t,n,e){let r=t.controls;if(!(n?Object.keys(r):r).length)throw new S(1e3,"");if(!pE(r,e))throw new S(1001,"")}function mE(t,n,e){t._forEachChild((r,i)=>{if(e[i]===void 0)throw new S(-1002,"")})}var Ta=class{_pendingDirty=!1;_hasOwnPendingAsyncValidator=null;_pendingTouched=!1;_onCollectionChange=()=>{};_updateOn;_hasRequired=Z(!1);_parent=null;_asyncValidationSubscription;_composedValidatorFn;_composedAsyncValidatorFn;_rawValidators;_rawAsyncValidators;value;constructor(n,e){this._assignValidators(n),this._assignAsyncValidators(e)}get validator(){return this._composedValidatorFn}set validator(n){this._rawValidators=this._composedValidatorFn=n,this._updateHasRequiredValidator()}get asyncValidator(){return this._composedAsyncValidatorFn}set asyncValidator(n){this._rawAsyncValidators=this._composedAsyncValidatorFn=n}get parent(){return this._parent}get status(){return te(this.statusReactive)}set status(n){te(()=>this.statusReactive.set(n))}_status=gt(()=>this.statusReactive());statusReactive=Z(void 0);get valid(){return this.status===Bl}get invalid(){return this.status===bf}get pending(){return this.status===ka}get disabled(){return this.status===Ul}get enabled(){return this.status!==Ul}errors;get pristine(){return te(this.pristineReactive)}set pristine(n){te(()=>this.pristineReactive.set(n))}_pristine=gt(()=>this.pristineReactive());pristineReactive=Z(!0);get dirty(){return!this.pristine}get touched(){return te(this.touchedReactive)}set touched(n){te(()=>this.touchedReactive.set(n))}_touched=gt(()=>this.touchedReactive());touchedReactive=Z(!1);get untouched(){return!this.touched}_events=new D;events=this._events.asObservable();valueChanges;statusChanges;get updateOn(){return this._updateOn?this._updateOn:this.parent?this.parent.updateOn:"change"}setValidators(n){this._assignValidators(n)}setAsyncValidators(n){this._assignAsyncValidators(n)}addValidators(n){this.setValidators(WS(n,this._rawValidators))}addAsyncValidators(n){this.setAsyncValidators(WS(n,this._rawAsyncValidators))}removeValidators(n){this.setValidators(GS(n,this._rawValidators))}removeAsyncValidators(n){this.setAsyncValidators(GS(n,this._rawAsyncValidators))}hasValidator(n){return yf(this._rawValidators,n)}hasAsyncValidator(n){return yf(this._rawAsyncValidators,n)}clearValidators(){this.validator=null}clearAsyncValidators(){this.asyncValidator=null}markAsTouched(n={}){let e=this.touched===!1;this.touched=!0;let r=n.sourceControl??this;n.onlySelf||this._parent?.markAsTouched(X(y({},n),{sourceControl:r})),e&&n.emitEvent!==!1&&this._events.next(new $l(!0,r))}markAllAsDirty(n={}){this.markAsDirty({onlySelf:!0,emitEvent:n.emitEvent,sourceControl:this}),this._forEachChild(e=>e.markAllAsDirty(n))}markAllAsTouched(n={}){this.markAsTouched({onlySelf:!0,emitEvent:n.emitEvent,sourceControl:this}),this._forEachChild(e=>e.markAllAsTouched(n))}markAsUntouched(n={}){let e=this.touched===!0;this.touched=!1,this._pendingTouched=!1;let r=n.sourceControl??this;this._forEachChild(i=>{i.markAsUntouched({onlySelf:!0,emitEvent:n.emitEvent,sourceControl:r})}),n.onlySelf||this._parent?._updateTouched(n,r),e&&n.emitEvent!==!1&&this._events.next(new $l(!1,r))}markAsDirty(n={}){let e=this.pristine===!0;this.pristine=!1;let r=n.sourceControl??this;n.onlySelf||this._parent?.markAsDirty(X(y({},n),{sourceControl:r})),e&&n.emitEvent!==!1&&this._events.next(new zl(!1,r))}markAsPristine(n={}){let e=this.pristine===!1;this.pristine=!0,this._pendingDirty=!1;let r=n.sourceControl??this;this._forEachChild(i=>{i.markAsPristine({onlySelf:!0,emitEvent:n.emitEvent})}),n.onlySelf||this._parent?._updatePristine(n,r),e&&n.emitEvent!==!1&&this._events.next(new zl(!0,r))}markAsPending(n={}){this.status=ka;let e=n.sourceControl??this;n.emitEvent!==!1&&(this._events.next(new Na(this.status,e)),this.statusChanges.emit(this.status)),n.onlySelf||this._parent?.markAsPending(X(y({},n),{sourceControl:e}))}disable(n={}){let e=this._parentMarkedDirty(n.onlySelf);this.status=Ul,this.errors=null,this._forEachChild(i=>{i.disable(X(y({},n),{onlySelf:!0}))}),this._updateValue();let r=n.sourceControl??this;n.emitEvent!==!1&&(this._events.next(new xf(this.value,r)),this._events.next(new Na(this.status,r)),this.valueChanges.emit(this.value),this.statusChanges.emit(this.status)),this._updateAncestors(X(y({},n),{skipPristineCheck:e}),this),this._onDisabledChange.forEach(i=>i(!0))}enable(n={}){let e=this._parentMarkedDirty(n.onlySelf);this.status=Bl,this._forEachChild(r=>{r.enable(X(y({},n),{onlySelf:!0}))}),this.updateValueAndValidity({onlySelf:!0,emitEvent:n.emitEvent}),this._updateAncestors(X(y({},n),{skipPristineCheck:e}),this),this._onDisabledChange.forEach(r=>r(!1))}_updateAncestors(n,e){n.onlySelf||(this._parent?.updateValueAndValidity(n),n.skipPristineCheck||this._parent?._updatePristine({},e),this._parent?._updateTouched({},e))}setParent(n){this._parent=n}getRawValue(){return this.value}updateValueAndValidity(n={}){if(this._setInitialStatus(),this._updateValue(),this.enabled){let r=this._cancelExistingSubscription();this.errors=this._runValidator(),this.status=this._calculateStatus(),(this.status===Bl||this.status===ka)&&this._runAsyncValidator(r,n.emitEvent)}let e=n.sourceControl??this;n.emitEvent!==!1&&(this._events.next(new xf(this.value,e)),this._events.next(new Na(this.status,e)),this.valueChanges.emit(this.value),this.statusChanges.emit(this.status)),n.onlySelf||this._parent?.updateValueAndValidity(X(y({},n),{sourceControl:e}))}_updateTreeValidity(n={emitEvent:!0}){this._forEachChild(e=>e._updateTreeValidity(n)),this.updateValueAndValidity({onlySelf:!0,emitEvent:n.emitEvent})}_setInitialStatus(){this.status=this._allControlsDisabled()?Ul:Bl}_runValidator(){return this.validator?this.validator(this):null}_runAsyncValidator(n,e){if(this.asyncValidator){this.status=ka,this._hasOwnPendingAsyncValidator={emitEvent:e!==!1,shouldHaveEmitted:n!==!1};let r=iE(this.asyncValidator(this));this._asyncValidationSubscription=r.subscribe(i=>{this._hasOwnPendingAsyncValidator=null,this.setErrors(i,{emitEvent:e,shouldHaveEmitted:n})})}}_cancelExistingSubscription(){if(this._asyncValidationSubscription){this._asyncValidationSubscription.unsubscribe();let n=(this._hasOwnPendingAsyncValidator?.emitEvent||this._hasOwnPendingAsyncValidator?.shouldHaveEmitted)??!1;return this._hasOwnPendingAsyncValidator=null,n}return!1}setErrors(n,e={}){this.errors=n,this._updateControlsErrors(e.emitEvent!==!1,this,e.shouldHaveEmitted)}get(n){let e=n;return e==null||(Array.isArray(e)||(e=e.split(".")),e.length===0)?null:e.reduce((r,i)=>r&&r._find(i),this)}getError(n,e){let r=e?this.get(e):this;return r?.errors?r.errors[n]:null}hasError(n,e){return!!this.getError(n,e)}get root(){let n=this;for(;n._parent;)n=n._parent;return n}_updateControlsErrors(n,e,r){this.status=this._calculateStatus(),n&&this.statusChanges.emit(this.status),(n||r)&&this._events.next(new Na(this.status,e)),this._parent&&this._parent._updateControlsErrors(n,e,r)}_initObservables(){this.valueChanges=new F,this.statusChanges=new F}_calculateStatus(){return this._allControlsDisabled()?Ul:this.errors?bf:this._hasOwnPendingAsyncValidator||this._anyControlsHaveStatus(ka)?ka:this._anyControlsHaveStatus(bf)?bf:Bl}_anyControlsHaveStatus(n){return this._anyControls(e=>e.status===n)}_anyControlsDirty(){return this._anyControls(n=>n.dirty)}_anyControlsTouched(){return this._anyControls(n=>n.touched)}_updatePristine(n,e){let r=!this._anyControlsDirty(),i=this.pristine!==r;this.pristine=r,n.onlySelf||this._parent?._updatePristine(n,e),i&&this._events.next(new zl(this.pristine,e))}_updateTouched(n={},e){this.touched=this._anyControlsTouched(),this._events.next(new $l(this.touched,e)),n.onlySelf||this._parent?._updateTouched(n,e)}_onDisabledChange=[];_registerOnCollectionChange(n){this._onCollectionChange=n}_setUpdateStrategy(n){If(n)&&n.updateOn!=null&&(this._updateOn=n.updateOn)}_parentMarkedDirty(n){return!n&&!!this._parent?.dirty&&!this._parent._anyControlsDirty()}_find(n){return null}_assignValidators(n){this._rawValidators=Array.isArray(n)?n.slice():n,this._composedValidatorFn=AF(this._rawValidators),this._updateHasRequiredValidator()}_assignAsyncValidators(n){this._rawAsyncValidators=Array.isArray(n)?n.slice():n,this._composedAsyncValidatorFn=RF(this._rawAsyncValidators)}_updateHasRequiredValidator(){te(()=>this._hasRequired.set(this.hasValidator($e.required)))}};function pE(t,n){return Object.hasOwn(t,n)}function OF(t){return t.tagName==="INPUT"||t.tagName==="SELECT"||t.tagName==="TEXTAREA"}function FF(t,n,e,r){switch(e){case"name":t.setAttribute(n,e,r);break;case"disabled":case"readonly":case"required":r?t.setAttribute(n,e,""):t.removeAttribute(n,e);break;case"max":case"min":case"minLength":case"maxLength":r!==void 0?t.setAttribute(n,e,r.toString()):t.removeAttribute(n,e);break}}var $b=class{kind;context;control;message;constructor({kind:n,context:e,control:r}){this.kind=n,this.context=e,this.control=r}};function PF(t){return typeof t=="number"?t:parseInt(t,10)}var Mf=(()=>{class t{_validator=vf;_onChange;_enabled;ngOnChanges(e){if(this.inputName in e){let r=this.normalizeInput(e[this.inputName].currentValue);this._enabled=this.enabled(r),this._validator=this._enabled?this.createValidator(r):vf,this._onChange?.()}}validate(e){return this._validator(e)}registerOnValidatorChange(e){this._onChange=e}enabled(e){return e!=null}static \u0275fac=function(r){return new(r||t)};static \u0275dir=I({type:t,features:[Le]})}return t})();var LF={provide:lr,useExisting:at(()=>kf),multi:!0};var kf=(()=>{class t extends Mf{required;inputName="required";normalizeInput=T;createValidator=e=>JS;enabled(e){return e}static \u0275fac=(()=>{let e;return function(i){return(e||(e=Gt(t)))(i||t)}})();static \u0275dir=I({type:t,selectors:[["","required","","formControlName","",3,"type","checkbox"],["","required","","formControl","",3,"type","checkbox"],["","required","","ngModel","",3,"type","checkbox"]],hostVars:1,hostBindings:function(r,i){r&2&&ve("required",i._enabled?"":null)},inputs:{required:"required"},standalone:!1,features:[_e([LF]),Be]})}return t})();var VF={provide:lr,useExisting:at(()=>ev),multi:!0},ev=(()=>{class t extends Mf{email;inputName="email";normalizeInput=T;createValidator=e=>eE;enabled(e){return e}static \u0275fac=(()=>{let e;return function(i){return(e||(e=Gt(t)))(i||t)}})();static \u0275dir=I({type:t,selectors:[["","email","","formControlName",""],["","email","","formControl",""],["","email","","ngModel",""]],inputs:{email:"email"},standalone:!1,features:[_e([VF]),Be]})}return t})(),jF={provide:lr,useExisting:at(()=>tv),multi:!0},tv=(()=>{class t extends Mf{minlength;inputName="minlength";normalizeInput=e=>PF(e);createValidator=e=>tE(e);static \u0275fac=(()=>{let e;return function(i){return(e||(e=Gt(t)))(i||t)}})();static \u0275dir=I({type:t,selectors:[["","minlength","","formControlName",""],["","minlength","","formControl",""],["","minlength","","ngModel",""]],hostVars:1,hostBindings:function(r,i){r&2&&ve("minlength",i._enabled?i.minlength:null)},inputs:{minlength:"minlength"},standalone:!1,features:[_e([jF]),Be]})}return t})();var BF={provide:lr,useExisting:at(()=>nv),multi:!0},nv=(()=>{class t extends Mf{pattern;inputName="pattern";normalizeInput=e=>e;createValidator=e=>nE(e);static \u0275fac=(()=>{let e;return function(i){return(e||(e=Gt(t)))(i||t)}})();static \u0275dir=I({type:t,selectors:[["","pattern","","formControlName",""],["","pattern","","formControl",""],["","pattern","","ngModel",""]],hostVars:1,hostBindings:function(r,i){r&2&&ve("pattern",i._enabled?i.pattern:null)},inputs:{pattern:"pattern"},standalone:!1,features:[_e([BF]),Be]})}return t})(),UF=new v(""),Gl=new v("",{factory:()=>Nf}),Nf="always";function hE(t,n){return[...n.path,t]}function Wb(t,n,e=Nf){rv(t,n),n.valueAccessor.writeValue(t.value),(t.disabled||e==="always")&&n.valueAccessor.setDisabledState?.(t.disabled),zF(t,n),WF(t,n),$F(t,n),HF(t,n)}function qS(t,n,e=!0){let r=()=>{};n?.valueAccessor?.registerOnChange(r),n?.valueAccessor?.registerOnTouched(r),Sf(t,n),t&&(n._invokeOnDestroyCallbacks(),t._registerOnCollectionChange(()=>{}))}function wf(t,n){t.forEach(e=>{e.registerOnValidatorChange&&e.registerOnValidatorChange(n)})}function HF(t,n){if(n.valueAccessor.setDisabledState){let e=r=>{n.valueAccessor.setDisabledState(r)};t.registerOnDisabledChange(e),n._registerOnDestroy(()=>{t._unregisterOnDisabledChange(e)})}}function rv(t,n){let e=dE(t);n.validator!==null?t.setValidators($S(e,n.validator)):typeof e=="function"&&t.setValidators([e]);let r=uE(t);n.asyncValidator!==null?t.setAsyncValidators($S(r,n.asyncValidator)):typeof r=="function"&&t.setAsyncValidators([r]);let i=()=>t.updateValueAndValidity();wf(n._rawValidators,i),wf(n._rawAsyncValidators,i)}function Sf(t,n){let e=!1;if(t!==null){if(n.validator!==null){let i=dE(t);if(Array.isArray(i)&&i.length>0){let o=i.filter(a=>a!==n.validator);o.length!==i.length&&(e=!0,t.setValidators(o))}}if(n.asyncValidator!==null){let i=uE(t);if(Array.isArray(i)&&i.length>0){let o=i.filter(a=>a!==n.asyncValidator);o.length!==i.length&&(e=!0,t.setAsyncValidators(o))}}}let r=()=>{};return wf(n._rawValidators,r),wf(n._rawAsyncValidators,r),e}function zF(t,n){n.valueAccessor.registerOnChange(e=>{t._pendingValue=e,t._pendingChange=!0,t._pendingDirty=!0,t.updateOn==="change"&&gE(t,n)})}function $F(t,n){n.valueAccessor.registerOnTouched(()=>{t._pendingTouched=!0,t.updateOn==="blur"&&t._pendingChange&&gE(t,n),t.updateOn!=="submit"&&t.markAsTouched()})}function gE(t,n){t._pendingDirty&&t.markAsDirty(),t.setValue(t._pendingValue,{emitModelToViewChange:!1}),n.viewToModelUpdate(t._pendingValue),t._pendingChange=!1}function WF(t,n){let e=(r,i)=>{n.valueAccessor.writeValue(r),i&&n.viewToModelUpdate(r)};t.registerOnChange(e),n._registerOnDestroy(()=>{t._unregisterOnChange(e)})}function bE(t,n){t==null,rv(t,n)}function GF(t,n){return Sf(t,n)}function vE(t,n){if(!Object.hasOwn(t,"model"))return!1;let e=t.model;return e.isFirstChange()?!0:!Object.is(n,e.currentValue)}function qF(t){return Object.getPrototypeOf(t.constructor)===CF}function yE(t,n){t._syncPendingControls(),n.forEach(e=>{let r=e.control;r.updateOn==="submit"&&r._pendingChange&&(e.viewToModelUpdate(r._pendingValue),r._pendingChange=!1)})}function YF(t,n){if(!n)return null;Array.isArray(n);let e,r,i;return n.forEach(o=>{o.constructor===bi?e=o:qF(o)?r=o:i=o}),i||r||e||null}function KF(t,n){let e=t.indexOf(n);e>-1&&t.splice(e,1)}var _E={provide:UF,useFactory:()=>{let t=f(Nn,{self:!0});return{setParseErrors:n=>{t.setParseErrorSource(n)},set onReset(n){t.onReset=n}}}},Nn=class extends _f{_parent=null;name=null;valueAccessor=null;isCustomControlBased=!1;userOnReset;resetSubscription;set onReset(n){this.userOnReset=n,this.resetSubscription?.unsubscribe(),this.resetSubscription=void 0,this.control&&(this.resetSubscription=this.control.events.subscribe(e=>{e instanceof vo&&this.control&&this.userOnReset?.(this.control.value)}),this.subscription?.add(this.resetSubscription))}isNativeFormElement=!1;rawValueAccessors;_selectedValueAccessor=null;get selectedValueAccessor(){return this._selectedValueAccessor??=YF(this,this.rawValueAccessors)}parseErrorsValidator=null;renderer;injector;requiredValidatorViaDi;subscription;customControlBindings=null;constructor(n,e,r){super(),this.injector=n,this.renderer=e,this.rawValueAccessors=r,this.injector?.get(dt)?.onDestroy(()=>{this.removeParseErrorsValidator(this.control),this.subscription?.unsubscribe()})}setupCustomControl(){this.subscription?.unsubscribe();let n=this.injector?.get(Ve);if(!this.control||!n)return;let e=n.markForCheck.bind(n);this.subscription=new be,this.subscription.add(this.control.valueChanges.subscribe(e)),this.subscription.add(this.control.statusChanges.subscribe(e)),this.resetSubscription?.unsubscribe(),this.resetSubscription=void 0,this.userOnReset&&(this.resetSubscription=this.control.events.subscribe(r=>{r instanceof vo&&this.control&&this.userOnReset?.(this.control.value)}),this.subscription.add(this.resetSubscription)),this.parseErrorsValidator&&this.control.addValidators(this.parseErrorsValidator)}ngControlCreate(n){!n.nativeElement.hasAttribute?.("ngNoCva")&&(this.rawValueAccessors&&this.rawValueAccessors.length>0||this.valueAccessor!==null)||!n.customControl||(this.isCustomControlBased=!0,n.listenToCustomControlModel(i=>{this.control?.markAsDirty(),this.control?.setValue(i,{emitModelToViewChange:!1}),this.viewToModelUpdate(i)}),n.listenToCustomControlOutput("touch",()=>{this.control?.markAsTouched()}),this.customControlBindings={},this.isNativeFormElement=OF(n.nativeElement),this.requiredValidatorViaDi=this._rawValidators.find(i=>i instanceof kf))}ngControlUpdate(n,e){if(!this.isCustomControlBased)return;let r=this.control,i=this.customControlBindings;Object.is(i.value,r.value)||(i.value=r.value,n.setCustomControlModelInput(r.value)),this.bindControlProperty(n,i,"touched",r.touched),this.bindControlProperty(n,i,"dirty",r.dirty),this.bindControlProperty(n,i,"valid",r.valid),this.bindControlProperty(n,i,"invalid",r.invalid),this.bindControlProperty(n,i,"pending",r.pending),this.bindControlProperty(n,i,"disabled",r.disabled),this.shouldBindRequired&&this.bindControlProperty(n,i,"required",this.isRequired);let o=r.errors;if(i.errors!==o){i.errors=o;let a=this._convertErrors(o);n.setInputOnDirectives("errors",a)}}get isRequired(){return(this.requiredValidatorViaDi?._enabled||this.control?._hasRequired())??!1}get shouldBindRequired(){return!0}bindControlProperty(n,e,r,i){if(e[r]===i)return;e[r]=i;let o=n.setInputOnDirectives(r,i);this.isNativeFormElement&&!o&&(r==="disabled"||r==="required")&&this.renderer&&FF(this.renderer,n.nativeElement,r,i)}_convertErrors(n){if(n===null)return[];let e=this.control;return Object.entries(n).map(([r,i])=>new $b({context:i,kind:r,control:e}))}setParseErrorSource(n){if(n===void 0)return;let e=null,r=gt(()=>{let i=n();return i.length===0?null:i.reduce((o,a)=>(o[a.kind]=a,o),{})});this.parseErrorsValidator=(()=>e).bind(this),on(()=>{e=r(),this.control?.updateValueAndValidity({emitEvent:!1})},{injector:this.injector})}removeParseErrorsValidator(n){this.parseErrorsValidator&&(n?.removeValidators(this.parseErrorsValidator),n?.updateValueAndValidity({emitEvent:!1}))}},Ef=class{_cd;constructor(n){this._cd=n}get isTouched(){return this._cd?.control?._touched?.(),!!this._cd?.control?.touched}get isUntouched(){return!!this._cd?.control?.untouched}get isPristine(){return this._cd?.control?._pristine?.(),!!this._cd?.control?.pristine}get isDirty(){return!!this._cd?.control?.dirty}get isValid(){return this._cd?.control?._status?.(),!!this._cd?.control?.valid}get isInvalid(){return!!this._cd?.control?.invalid}get isPending(){return!!this._cd?.control?.pending}get isSubmitted(){return this._cd?._submitted?.(),!!this._cd?.submitted}};var Ra=(()=>{class t extends Ef{constructor(e){super(e)}static \u0275fac=function(r){return new(r||t)(R(Nn,2))};static \u0275dir=I({type:t,selectors:[["","formControlName",""],["","ngModel",""],["","formControl",""]],hostVars:14,hostBindings:function(r,i){r&2&&ie("ng-untouched",i.isUntouched)("ng-touched",i.isTouched)("ng-pristine",i.isPristine)("ng-dirty",i.isDirty)("ng-valid",i.isValid)("ng-invalid",i.isInvalid)("ng-pending",i.isPending)},standalone:!1,features:[Be]})}return t})(),Tf=(()=>{class t extends Ef{constructor(e){super(e)}static \u0275fac=function(r){return new(r||t)(R(Vr,10))};static \u0275dir=I({type:t,selectors:[["","formGroupName",""],["","formArrayName",""],["","ngModelGroup",""],["","formGroup",""],["","formArray",""],["form",3,"ngNoForm",""],["","ngForm",""]],hostVars:16,hostBindings:function(r,i){r&2&&ie("ng-untouched",i.isUntouched)("ng-touched",i.isTouched)("ng-pristine",i.isPristine)("ng-dirty",i.isDirty)("ng-valid",i.isValid)("ng-invalid",i.isInvalid)("ng-pending",i.isPending)("ng-submitted",i.isSubmitted)},standalone:!1,features:[Be]})}return t})(),Aa=class extends Ta{constructor(n,e,r){super(Qb(e),Jb(r,e)),this.controls=n,this._initObservables(),this._setUpdateStrategy(e),this._setUpControls(),this.updateValueAndValidity({onlySelf:!0,emitEvent:!!this.asyncValidator})}controls;registerControl(n,e){let r=this._find(n);return r||(this.controls[n]=e,e.setParent(this),e._registerOnCollectionChange(this._onCollectionChange),e)}addControl(n,e,r={}){this.registerControl(n,e),this.updateValueAndValidity({emitEvent:r.emitEvent}),this._onCollectionChange()}removeControl(n,e={}){let r=this._find(n);r&&r._registerOnCollectionChange(()=>{}),delete this.controls[n],this.updateValueAndValidity({emitEvent:e.emitEvent}),this._onCollectionChange()}setControl(n,e,r={}){let i=this._find(n);i&&i._registerOnCollectionChange(()=>{}),delete this.controls[n],e&&this.registerControl(n,e),this.updateValueAndValidity({emitEvent:r.emitEvent}),this._onCollectionChange()}contains(n){return this._find(n)?.enabled===!0}setValue(n,e={}){te(()=>{mE(this,!0,n),Object.keys(n).forEach(r=>{fE(this,!0,r),this.controls[r].setValue(n[r],{onlySelf:!0,emitEvent:e.emitEvent})}),this.updateValueAndValidity(e)})}patchValue(n,e={}){n!=null&&(Object.keys(n).forEach(r=>{let i=this._find(r);i&&i.patchValue(n[r],{onlySelf:!0,emitEvent:e.emitEvent})}),this.updateValueAndValidity(e))}reset(n={},e={}){this._forEachChild((r,i)=>{r.reset(n?n[i]:null,X(y({},e),{onlySelf:!0}))}),this._updatePristine(e,this),this._updateTouched(e,this),this.updateValueAndValidity(e),e?.emitEvent!==!1&&this._events.next(new vo(this))}getRawValue(){return this._reduceChildren({},(n,e,r)=>(n[r]=e.getRawValue(),n))}_syncPendingControls(){let n=this._reduceChildren(!1,(e,r)=>r._syncPendingControls()?!0:e);return n&&this.updateValueAndValidity({onlySelf:!0}),n}_forEachChild(n){Object.keys(this.controls).forEach(e=>{let r=this.controls[e];r&&n(r,e)})}_setUpControls(){this._forEachChild(n=>{n.setParent(this),n._registerOnCollectionChange(this._onCollectionChange)})}_updateValue(){this.value=this._reduceValue()}_anyControls(n){for(let[e,r]of Object.entries(this.controls))if(this.contains(e)&&n(r))return!0;return!1}_reduceValue(){let n={};return this._reduceChildren(n,(e,r,i)=>((r.enabled||this.disabled)&&(e[i]=r.value),e))}_reduceChildren(n,e){let r=n;return this._forEachChild((i,o)=>{r=e(r,i,o)}),r}_allControlsDisabled(){for(let n of Object.keys(this.controls))if(this.controls[n].enabled)return!1;return Object.keys(this.controls).length>0||this.disabled}_find(n){return pE(this.controls,n)?this.controls[n]:null}};var Gb=class extends Aa{};var ZF={provide:Vr,useExisting:at(()=>_o)},Hl=Promise.resolve(),_o=(()=>{class t extends Vr{callSetDisabledState;get submitted(){return te(this.submittedReactive)}_submitted=gt(()=>this.submittedReactive());submittedReactive=Z(!1);_directives=new Set;form;ngSubmit=new F;options;constructor(e,r,i){super(),this.callSetDisabledState=i,this.form=new Aa({},Zb(e),Xb(r))}ngAfterViewInit(){this._setUpdateStrategy()}get formDirective(){return this}get control(){return this.form}get path(){return[]}get controls(){return this.form.controls}addControl(e){Hl.then(()=>{let r=this._findContainer(e.path);e.control=r.registerControl(e.name,e.control),e._setupWithForm(this.callSetDisabledState),e.control.updateValueAndValidity({emitEvent:!1}),this._directives.add(e)})}getControl(e){return this.form.get(e.path)}removeControl(e){Hl.then(()=>{this._findContainer(e.path)?.removeControl(e.name),this._directives.delete(e)})}addFormGroup(e){Hl.then(()=>{let r=this._findContainer(e.path),i=new Aa({});bE(i,e),r.registerControl(e.name,i),i.updateValueAndValidity({emitEvent:!1})})}removeFormGroup(e){Hl.then(()=>{this._findContainer(e.path)?.removeControl?.(e.name)})}getFormGroup(e){return this.form.get(e.path)}updateModel(e,r){Hl.then(()=>{this.form.get(e.path).setValue(r)})}setValue(e){this.control.setValue(e)}onSubmit(e){return this.submittedReactive.set(!0),yE(this.form,this._directives),this.ngSubmit.emit(e),this.form._events.next(new Cf(this.control)),e?.target?.method==="dialog"}onReset(){this.resetForm()}resetForm(e=void 0){this.form.reset(e),this.submittedReactive.set(!1)}_setUpdateStrategy(){this.options&&this.options.updateOn!=null&&(this.form._updateOn=this.options.updateOn)}_findContainer(e){return e.pop(),e.length?this.form.get(e):this.form}static \u0275fac=function(r){return new(r||t)(R(lr,10),R(Df,10),R(Gl,8))};static \u0275dir=I({type:t,selectors:[["form",3,"ngNoForm","",3,"formGroup","",3,"formArray",""],["ng-form"],["","ngForm",""]],hostBindings:function(r,i){r&1&&ge("submit",function(a){return i.onSubmit(a)})("reset",function(){return i.onReset()})},inputs:{options:[0,"ngFormOptions","options"]},outputs:{ngSubmit:"ngSubmit"},exportAs:["ngForm"],standalone:!1,features:[_e([ZF]),Be]})}return t})();function YS(t,n){let e=t.indexOf(n);e>-1&&t.splice(e,1)}function KS(t){return typeof t=="object"&&t!==null&&Object.keys(t).length===2&&"value"in t&&"disabled"in t}var Wl=class extends Ta{defaultValue=null;_onChange=[];_pendingValue;_pendingChange=!1;constructor(n=null,e,r){super(Qb(e),Jb(r,e)),this._applyFormState(n),this._setUpdateStrategy(e),this._initObservables(),this.updateValueAndValidity({onlySelf:!0,emitEvent:!!this.asyncValidator}),If(e)&&(e.nonNullable||e.initialValueIsDefault)&&(KS(n)?this.defaultValue=n.value:this.defaultValue=n)}setValue(n,e={}){te(()=>{this.value=this._pendingValue=n,this._onChange.length&&e.emitModelToViewChange!==!1&&this._onChange.forEach(r=>r(this.value,e.emitViewToModelChange!==!1)),this.updateValueAndValidity(e)})}patchValue(n,e={}){this.setValue(n,e)}reset(n=this.defaultValue,e={}){this._applyFormState(n),this.markAsPristine(e),this.markAsUntouched(e),this.setValue(this.value,e),e.overwriteDefaultValue&&(this.defaultValue=this.value),this._pendingChange=!1,e?.emitEvent!==!1&&this._events.next(new vo(this))}_updateValue(){}_anyControls(n){return!1}_allControlsDisabled(){return this.disabled}registerOnChange(n){this._onChange.push(n)}_unregisterOnChange(n){YS(this._onChange,n)}registerOnDisabledChange(n){this._onDisabledChange.push(n)}_unregisterOnDisabledChange(n){YS(this._onDisabledChange,n)}_forEachChild(n){}_syncPendingControls(){return this.updateOn==="submit"&&(this._pendingDirty&&this.markAsDirty(),this._pendingTouched&&this.markAsTouched(),this._pendingChange)?(this.setValue(this._pendingValue,{onlySelf:!0,emitModelToViewChange:!1}),!0):!1}_applyFormState(n){KS(n)?(this.value=this._pendingValue=n.value,n.disabled?this.disable({onlySelf:!0,emitEvent:!1}):this.enable({onlySelf:!0,emitEvent:!1})):this.value=this._pendingValue=n}};var XF=t=>t instanceof Wl;var QF=(()=>{class t extends Vr{callSetDisabledState;get submitted(){return te(this._submittedReactive)}set submitted(e){this._submittedReactive.set(e)}_submitted=gt(()=>this._submittedReactive());_submittedReactive=Z(!1);_oldForm;_onCollectionChange=()=>this._updateDomValue();directives=[];constructor(e,r,i){super(),this.callSetDisabledState=i,this._setValidators(e),this._setAsyncValidators(r)}ngOnChanges(e){this.onChanges(e)}ngOnDestroy(){this.onDestroy()}onChanges(e){if(!this.form)throw new S(1052,!1);Object.hasOwn(e,"form")&&(this._updateValidators(),this._updateDomValue(),this._updateRegistrations(),this._oldForm=this.form)}onDestroy(){this.form&&(Sf(this.form,this),this.form._onCollectionChange===this._onCollectionChange&&this.form._registerOnCollectionChange(()=>{}))}get formDirective(){return this}get path(){return[]}addControl(e){let r=this.form.get(e.path);if(!r)throw new S(-1055,!1);return e._setupWithForm(r,this.callSetDisabledState),r.updateValueAndValidity({emitEvent:!1}),this.directives.push(e),r}getControl(e){return this.form.get(e.path)}removeControl(e){qS(e.control||null,e,!1),KF(this.directives,e)}addFormGroup(e){this._setUpFormContainer(e)}removeFormGroup(e){this._cleanUpFormContainer(e)}getFormGroup(e){return this.form.get(e.path)}getFormArray(e){return this.form.get(e.path)}addFormArray(e){this._setUpFormContainer(e)}removeFormArray(e){this._cleanUpFormContainer(e)}updateModel(e,r){this.form.get(e.path).setValue(r)}onReset(){this.resetForm()}resetForm(e=void 0,r={}){this.form.reset(e,r),this._submittedReactive.set(!1)}onSubmit(e){return this.submitted=!0,yE(this.form,this.directives),this.ngSubmit.emit(e),this.form._events.next(new Cf(this.control)),e?.target?.method==="dialog"}_updateDomValue(){this.directives.forEach(e=>{let r=e.control,i=this.form.get(e.path);r!==i&&(qS(r||null,e),XF(i)&&e._setupWithForm(i,this.callSetDisabledState))}),this.form._updateTreeValidity({emitEvent:!1})}_setUpFormContainer(e){let r=this.form.get(e.path);bE(r,e),r.updateValueAndValidity({emitEvent:!1})}_cleanUpFormContainer(e){let r=this.form?.get(e.path);r&&GF(r,e)&&r.updateValueAndValidity({emitEvent:!1})}_updateRegistrations(){this.form._registerOnCollectionChange(this._onCollectionChange),this._oldForm?._registerOnCollectionChange(()=>{})}_updateValidators(){rv(this.form,this),this._oldForm&&Sf(this._oldForm,this)}static \u0275fac=function(r){return new(r||t)(R(lr,10),R(Df,10),R(Gl,8))};static \u0275dir=I({type:t,features:[Be,Le]})}return t})(),JF={provide:Vr,useExisting:at(()=>xo)},xo=(()=>{class t extends QF{form=null;ngSubmit=new F;get control(){return this.form}static \u0275fac=(()=>{let e;return function(i){return(e||(e=Gt(t)))(i||t)}})();static \u0275dir=I({type:t,selectors:[["","formGroup",""]],hostBindings:function(r,i){r&1&&ge("submit",function(a){return i.onSubmit(a)})("reset",function(){return i.onReset()})},inputs:{form:[0,"formGroup","form"]},outputs:{ngSubmit:"ngSubmit"},exportAs:["ngForm"],standalone:!1,features:[_e([JF]),Be]})}return t})(),eP={provide:Nn,useExisting:at(()=>ql)},ZS=Promise.resolve(),ql=(()=>{class t extends Nn{_changeDetectorRef;callSetDisabledState;control=new Wl;static ngAcceptInputType_isDisabled;_registered=!1;_ngModelInjector;viewModel;name="";isDisabled;model;options;update=new F;constructor(e,r,i,o,a,s,l,c){super(l,c,o),this._changeDetectorRef=a,this.callSetDisabledState=s,this._parent=e,this._setValidators(r),this._setAsyncValidators(i)}ngOnChanges(e){if(this._registered,this._checkForErrors(),!this._registered||"name"in e){if(this._registered&&(this._checkName(),this.formDirective)){let r=e.name.previousValue;this.formDirective.removeControl({name:r,path:this._getPath(r)})}this._setUpControl()}"isDisabled"in e&&this._updateDisabled(e),vE(e,this.viewModel)&&(this._updateValue(this.model),this.viewModel=this.model)}ngOnDestroy(){this.formDirective?.removeControl(this)}\u0275ngControlCreate(e){super.ngControlCreate(e)}\u0275ngControlUpdate(e){super.ngControlUpdate(e,!1)}get shouldBindRequired(){return!1}get path(){return this._getPath(this.name)}get formDirective(){return this._parent?this._parent.formDirective:null}viewToModelUpdate(e){this.viewModel=e,this.update.emit(e)}_setUpControl(){this._setUpdateStrategy(),this._isStandalone()?this._setUpStandalone():this.formDirective.addControl(this),this._registered=!0}_setUpdateStrategy(){this.options&&this.options.updateOn!=null&&(this.control._updateOn=this.options.updateOn)}_isStandalone(){return!this._parent||!!(this.options&&this.options.standalone)}_setUpStandalone(){this.isCustomControlBased?this.setupCustomControl():(this.valueAccessor??=this.selectedValueAccessor,Wb(this.control,this,this.callSetDisabledState)),this.control.updateValueAndValidity({emitEvent:!1})}_setupWithForm(e){this.isCustomControlBased?this.setupCustomControl():(this.valueAccessor??=this.selectedValueAccessor,Wb(this.control,this,e))}_checkForErrors(){this._checkName()}_checkName(){this.options&&this.options.name&&(this.name=this.options.name),!this._isStandalone()&&this.name}_updateValue(e){ZS.then(()=>{this.control.setValue(e,{emitViewToModelChange:!1}),this._changeDetectorRef?.markForCheck()})}_updateDisabled(e){let r=e.isDisabled.currentValue,i=r!==0&&T(r);ZS.then(()=>{i&&!this.control.disabled?this.control.disable():!i&&this.control.disabled&&this.control.enable(),this._changeDetectorRef?.markForCheck()})}_getPath(e){return this._parent?hE(e,this._parent):[e]}static \u0275fac=function(r){return new(r||t)(R(Vr,9),R(lr,10),R(Df,10),R(yo,10),R(Ve,8),R(Gl,8),R(pe,8),R(Te,8))};static \u0275dir=I({type:t,selectors:[["","ngModel","",3,"formControlName","",3,"formControl",""]],inputs:{name:"name",isDisabled:[0,"disabled","isDisabled"],model:[0,"ngModel","model"],options:[0,"ngModelOptions","options"]},outputs:{update:"ngModelChange"},exportAs:["ngModel"],standalone:!1,features:[_e([eP,_E]),Be,Le,nu(null)]})}return t})();var Af=(()=>{class t{static \u0275fac=function(r){return new(r||t)};static \u0275dir=I({type:t,selectors:[["form",3,"ngNoForm","",3,"ngNativeValidate",""]],hostAttrs:["novalidate",""],standalone:!1})}return t})();var qb=class extends Ta{constructor(n,e,r){super(Qb(e),Jb(r,e)),this.controls=n,this._initObservables(),this._setUpdateStrategy(e),this._setUpControls(),this.updateValueAndValidity({onlySelf:!0,emitEvent:!!this.asyncValidator})}controls;at(n){return this.controls[this._adjustIndex(n)]}push(n,e={}){Array.isArray(n)?n.forEach(r=>{this.controls.push(r),this._registerControl(r)}):(this.controls.push(n),this._registerControl(n)),this.updateValueAndValidity({emitEvent:e.emitEvent}),this._onCollectionChange()}insert(n,e,r={}){this.controls.splice(n,0,e),this._registerControl(e),this.updateValueAndValidity({emitEvent:r.emitEvent})}removeAt(n,e={}){let r=this._adjustIndex(n);r<0&&(r=0),this.controls[r]&&this.controls[r]._registerOnCollectionChange(()=>{}),this.controls.splice(r,1),this.updateValueAndValidity({emitEvent:e.emitEvent})}setControl(n,e,r={}){let i=this._adjustIndex(n);i<0&&(i=0),this.controls[i]&&this.controls[i]._registerOnCollectionChange(()=>{}),this.controls.splice(i,1),e&&(this.controls.splice(i,0,e),this._registerControl(e)),this.updateValueAndValidity({emitEvent:r.emitEvent}),this._onCollectionChange()}get length(){return this.controls.length}setValue(n,e={}){te(()=>{mE(this,!1,n),n.forEach((r,i)=>{fE(this,!1,i),this.at(i).setValue(r,{onlySelf:!0,emitEvent:e.emitEvent})}),this.updateValueAndValidity(e)})}patchValue(n,e={}){n!=null&&(n.forEach((r,i)=>{this.at(i)&&this.at(i).patchValue(r,{onlySelf:!0,emitEvent:e.emitEvent})}),this.updateValueAndValidity(e))}reset(n=[],e={}){this._forEachChild((r,i)=>{r.reset(n[i],X(y({},e),{onlySelf:!0}))}),this._updatePristine(e,this),this._updateTouched(e,this),this.updateValueAndValidity(e),e?.emitEvent!==!1&&this._events.next(new vo(this))}getRawValue(){return this.controls.map(n=>n.getRawValue())}clear(n={}){this.controls.length<1||(this._forEachChild(e=>e._registerOnCollectionChange(()=>{})),this.controls.splice(0),this.updateValueAndValidity({emitEvent:n.emitEvent}))}_adjustIndex(n){return n<0?n+this.length:n}_syncPendingControls(){let n=this.controls.reduce((e,r)=>r._syncPendingControls()?!0:e,!1);return n&&this.updateValueAndValidity({onlySelf:!0}),n}_forEachChild(n){this.controls.forEach((e,r)=>{n(e,r)})}_updateValue(){this.value=this.controls.filter(n=>n.enabled||this.disabled).map(n=>n.value)}_anyControls(n){return this.controls.some(e=>e.enabled&&n(e))}_setUpControls(){this._forEachChild(n=>this._registerControl(n))}_allControlsDisabled(){for(let n of this.controls)if(n.enabled)return!1;return this.controls.length>0||this.disabled}_registerControl(n){n.setParent(this),n._registerOnCollectionChange(this._onCollectionChange)}_find(n){return this.at(n)??null}};var xE=new v("");var tP={provide:Nn,useExisting:at(()=>iv)},iv=(()=>{class t extends Nn{_ngModelWarningConfig;_added=!1;viewModel;control;name=null;set isDisabled(e){}model;update=new F;static _ngModelWarningSentOnce=!1;_ngModelWarningSent=!1;constructor(e,r,i,o,a,s,l){super(l,s,o),this._ngModelWarningConfig=a,this._parent=e,this._setValidators(r),this._setAsyncValidators(i)}_setupWithForm(e,r){this.control=e,this.isCustomControlBased?this.setupCustomControl():(this.valueAccessor??=this.selectedValueAccessor,Wb(e,this,r))}ngOnChanges(e){this._added||this._setUpControl(),vE(e,this.viewModel)&&(this.viewModel=this.model,this.formDirective.updateModel(this,this.model))}ngOnDestroy(){this.formDirective?.removeControl(this)}viewToModelUpdate(e){this.viewModel=e,this.update.emit(e)}get path(){return hE(this.name==null?this.name:this.name.toString(),this._parent)}get formDirective(){return this._parent?this._parent.formDirective:null}_setUpControl(){this.control=this.formDirective.addControl(this),this._added=!0}\u0275ngControlCreate(e){super.ngControlCreate(e)}\u0275ngControlUpdate(e){this.isCustomControlBased&&(this._added||this._setUpControl(),super.ngControlUpdate(e,!0))}static \u0275fac=function(r){return new(r||t)(R(Vr,13),R(lr,10),R(Df,10),R(yo,10),R(xE,8),R(Te,8),R(pe,8))};static \u0275dir=I({type:t,selectors:[["","formControlName",""]],inputs:{name:[0,"formControlName","name"],isDisabled:[0,"disabled","isDisabled"],model:[0,"ngModel","model"]},outputs:{update:"ngModelChange"},standalone:!1,features:[_e([tP,_E]),Be,Le,nu(null)]})}return t})();var CE=(()=>{class t{static \u0275fac=function(r){return new(r||t)};static \u0275mod=j({type:t});static \u0275inj=L({})}return t})();function XS(t){return!!t&&(t.asyncValidators!==void 0||t.validators!==void 0||t.updateOn!==void 0)}var wE=(()=>{class t{useNonNullable=!1;get nonNullable(){let e=new t;return e.useNonNullable=!0,e}group(e,r=null){let i=this._reduceControls(e),o={};return XS(r)?o=r:r!==null&&(o.validators=r.validator,o.asyncValidators=r.asyncValidator),new Aa(i,o)}record(e,r=null){let i=this._reduceControls(e);return new Gb(i,r)}control(e,r,i){let o={};return this.useNonNullable?(XS(r)?o=r:(o.validators=r,o.asyncValidators=i),new Wl(e,X(y({},o),{nonNullable:!0}))):new Wl(e,r,i)}array(e,r,i){let o=e.map(a=>this._createControl(a));return new qb(o,r,i)}_reduceControls(e){let r={};return Object.keys(e).forEach(i=>{r[i]=this._createControl(e[i])}),r}_createControl(e){if(e instanceof Wl)return e;if(e instanceof Ta)return e;if(Array.isArray(e)){let r=e[0],i=e.length>1?e[1]:null,o=e.length>2?e[2]:null;return this.control(r,i,o)}else return this.control(e)}static \u0275fac=function(r){return new(r||t)};static \u0275prov=M({token:t,factory:t.\u0275fac})}return t})();var Rf=(()=>{class t{static withConfig(e){return{ngModule:t,providers:[{provide:Gl,useValue:e.callSetDisabledState??Nf}]}}static \u0275fac=function(r){return new(r||t)};static \u0275mod=j({type:t});static \u0275inj=L({imports:[CE]})}return t})(),SE=(()=>{class t{static withConfig(e){return{ngModule:t,providers:[{provide:xE,useValue:e.warnOnNgModelWithFormControl??"always"},{provide:Gl,useValue:e.callSetDisabledState??Nf}]}}static \u0275fac=function(r){return new(r||t)};static \u0275mod=j({type:t});static \u0275inj=L({imports:[CE]})}return t})();var se=(function(t){return t[t.START=1]="START",t[t.END=2]="END",t})(se||{}),Oa=(function(t){return t[t.ACTIVE=0]="ACTIVE",t[t.INACTIVE=1]="INACTIVE",t})(Oa||{}),av=new v("_MatSlider"),EE=new v("_MatSliderThumb"),nP=new v("_MatSliderRangeThumb"),DE=new v("_MatSliderVisualThumb");var rP=(()=>{class t{_cdr=f(Ve);_ngZone=f(A);_slider=f(av);_renderer=f(Te);_listenerCleanups;discrete=!1;thumbPosition;valueIndicatorText;_ripple;_knob;_valueIndicatorContainer;_sliderInput;_sliderInputEl;_hoverRippleRef;_focusRippleRef;_activeRippleRef;_isHovered=!1;_isActive=!1;_isValueIndicatorVisible=!1;_hostElement=f(V).nativeElement;_platform=f(Ae);ngAfterViewInit(){let e=this._slider._getInput(this.thumbPosition);e&&(this._ripple.radius=24,this._sliderInput=e,this._sliderInputEl=this._sliderInput._hostElement,this._ngZone.runOutsideAngular(()=>{let r=this._sliderInputEl,i=this._renderer;this._listenerCleanups=[i.listen(r,"pointermove",this._onPointerMove),i.listen(r,"pointerdown",this._onDragStart),i.listen(r,"pointerup",this._onDragEnd),i.listen(r,"pointerleave",this._onMouseLeave),i.listen(r,"focus",this._onFocus),i.listen(r,"blur",this._onBlur)]}))}ngOnDestroy(){this._listenerCleanups?.forEach(e=>e())}_onPointerMove=e=>{if(this._sliderInput._isFocused)return;let r=this._hostElement.getBoundingClientRect(),i=this._slider._isCursorOnSliderThumb(e,r);this._isHovered=i,i?this._showHoverRipple():this._hideRipple(this._hoverRippleRef)};_onMouseLeave=()=>{this._isHovered=!1,this._hideRipple(this._hoverRippleRef)};_onFocus=()=>{this._hideRipple(this._hoverRippleRef),this._showFocusRipple(),this._hostElement.classList.add("mdc-slider__thumb--focused")};_onBlur=()=>{this._isActive||this._hideRipple(this._focusRippleRef),this._isHovered&&this._showHoverRipple(),this._hostElement.classList.remove("mdc-slider__thumb--focused")};_onDragStart=e=>{e.button===0&&(this._isActive=!0,this._showActiveRipple())};_onDragEnd=()=>{this._isActive=!1,this._hideRipple(this._activeRippleRef),this._sliderInput._isFocused||this._hideRipple(this._focusRippleRef),this._platform.SAFARI&&this._showHoverRipple()};_showHoverRipple(){this._isShowingRipple(this._hoverRippleRef)||(this._hoverRippleRef=this._showRipple({enterDuration:0,exitDuration:0}),this._hoverRippleRef?.element.classList.add("mat-mdc-slider-hover-ripple"))}_showFocusRipple(){this._isShowingRipple(this._focusRippleRef)||(this._focusRippleRef=this._showRipple({enterDuration:0,exitDuration:0},!0),this._focusRippleRef?.element.classList.add("mat-mdc-slider-focus-ripple"))}_showActiveRipple(){this._isShowingRipple(this._activeRippleRef)||(this._activeRippleRef=this._showRipple({enterDuration:225,exitDuration:400}),this._activeRippleRef?.element.classList.add("mat-mdc-slider-active-ripple"))}_isShowingRipple(e){return e?.state===zt.FADING_IN||e?.state===zt.VISIBLE}_showRipple(e,r){if(!this._slider.disabled&&(this._showValueIndicator(),this._slider._isRange&&this._slider._getThumb(this.thumbPosition===se.START?se.END:se.START)._showValueIndicator(),!(this._slider._globalRippleOptions?.disabled&&!r)))return this._ripple.launch({animation:this._slider._noopAnimations?{enterDuration:0,exitDuration:0}:e,centered:!0,persistent:!0})}_hideRipple(e){if(e?.fadeOut(),this._isShowingAnyRipple())return;this._slider._isRange||this._hideValueIndicator();let r=this._getSibling();r._isShowingAnyRipple()||(this._hideValueIndicator(),r._hideValueIndicator())}_showValueIndicator(){this._hostElement.classList.add("mdc-slider__thumb--with-indicator")}_hideValueIndicator(){this._hostElement.classList.remove("mdc-slider__thumb--with-indicator")}_getSibling(){return this._slider._getThumb(this.thumbPosition===se.START?se.END:se.START)}_getValueIndicatorContainer(){return this._valueIndicatorContainer?.nativeElement}_getKnob(){return this._knob.nativeElement}_isShowingAnyRipple(){return this._isShowingRipple(this._hoverRippleRef)||this._isShowingRipple(this._focusRippleRef)||this._isShowingRipple(this._activeRippleRef)}static \u0275fac=function(r){return new(r||t)};static \u0275cmp=(function(){let e=["knob"],r=["valueIndicatorContainer"];function i(o,a){if(o&1&&(b(0,"div",2,1)(2,"div",5)(3,"span",6),x(4),h()()()),o&2){let s=z();_(4),Bt(s.valueIndicatorText)}}return k({type:t,selectors:[["mat-slider-visual-thumb"]],viewQuery:function(a,s){if(a&1&&Dt(go,5)(e,5)(r,5),a&2){let l;J(l=ee())&&(s._ripple=l.first),J(l=ee())&&(s._knob=l.first),J(l=ee())&&(s._valueIndicatorContainer=l.first)}},hostAttrs:[1,"mdc-slider__thumb","mat-mdc-slider-visual-thumb"],inputs:{discrete:"discrete",thumbPosition:"thumbPosition",valueIndicatorText:"valueIndicatorText"},features:[_e([{provide:DE,useExisting:t}])],decls:4,vars:2,consts:[["knob",""],["valueIndicatorContainer",""],[1,"mdc-slider__value-indicator-container"],[1,"mdc-slider__thumb-knob"],["matRipple","",1,"mat-focus-indicator",3,"matRippleDisabled"],[1,"mdc-slider__value-indicator"],[1,"mdc-slider__value-indicator-text"]],template:function(a,s){a&1&&(B(0,i,5,1,"div",2),ye(1,"div",3,0)(3,"div",4)),a&2&&(U(s.discrete?0:-1),_(3),he("matRippleDisabled",!0))},dependencies:[go],styles:[`.mat-mdc-slider-visual-thumb .mat-ripple {
  height: 100%;
  width: 100%;
}

.mat-mdc-slider .mdc-slider__tick-marks {
  justify-content: start;
}
.mat-mdc-slider .mdc-slider__tick-marks .mdc-slider__tick-mark--active,
.mat-mdc-slider .mdc-slider__tick-marks .mdc-slider__tick-mark--inactive {
  position: absolute;
  left: 2px;
}
`],encapsulation:2})})()}return t})(),IE=(()=>{class t{_ngZone=f(A);_cdr=f(Ve);_elementRef=f(V);_dir=f(kn,{optional:!0});_globalRippleOptions=f(Ll,{optional:!0});_trackActive;_thumbs;_input;_inputs;get disabled(){return this._disabled}set disabled(e){this._disabled=e;let r=this._getInput(se.END),i=this._getInput(se.START);r&&(r.disabled=this._disabled),i&&(i.disabled=this._disabled)}_disabled=!1;get discrete(){return this._discrete}set discrete(e){this._discrete=e,this._updateValueIndicatorUIs()}_discrete=!1;get showTickMarks(){return this._showTickMarks}set showTickMarks(e){this._showTickMarks=e,this._hasViewInitialized&&(this._updateTickMarkUI(),this._updateTickMarkTrackUI())}_showTickMarks=!1;get min(){return this._min}set min(e){let r=e==null||isNaN(e)?this._min:e;this._min!==r&&this._updateMin(r)}_min=0;color;disableRipple=!1;_updateMin(e){let r=this._min;this._min=e,this._isRange?this._updateMinRange({old:r,new:e}):this._updateMinNonRange(e),this._onMinMaxOrStepChange()}_updateMinRange(e){let r=this._getInput(se.END),i=this._getInput(se.START),o=r.value,a=i.value;i.min=e.new,r.min=Math.max(e.new,i.value),i.max=Math.min(r.max,r.value),i._updateWidthInactive(),r._updateWidthInactive(),e.new<e.old?this._onTranslateXChangeBySideEffect(r,i):this._onTranslateXChangeBySideEffect(i,r),o!==r.value&&this._onValueChange(r),a!==i.value&&this._onValueChange(i)}_updateMinNonRange(e){let r=this._getInput(se.END);if(r){let i=r.value;r.min=e,r._updateThumbUIByValue(),this._updateTrackUI(r),i!==r.value&&this._onValueChange(r)}}get max(){return this._max}set max(e){let r=e==null||isNaN(e)?this._max:e;this._max!==r&&this._updateMax(r)}_max=100;_updateMax(e){let r=this._max;this._max=e,this._isRange?this._updateMaxRange({old:r,new:e}):this._updateMaxNonRange(e),this._onMinMaxOrStepChange()}_updateMaxRange(e){let r=this._getInput(se.END),i=this._getInput(se.START),o=r.value,a=i.value;r.max=e.new,i.max=Math.min(e.new,r.value),r.min=i.value,r._updateWidthInactive(),i._updateWidthInactive(),e.new>e.old?this._onTranslateXChangeBySideEffect(i,r):this._onTranslateXChangeBySideEffect(r,i),o!==r.value&&this._onValueChange(r),a!==i.value&&this._onValueChange(i)}_updateMaxNonRange(e){let r=this._getInput(se.END);if(r){let i=r.value;r.max=e,r._updateThumbUIByValue(),this._updateTrackUI(r),i!==r.value&&this._onValueChange(r)}}get step(){return this._step}set step(e){let r=isNaN(e)?this._step:e;this._step!==r&&this._updateStep(r)}_step=1;_updateStep(e){this._step=e,this._isRange?this._updateStepRange():this._updateStepNonRange(),this._onMinMaxOrStepChange()}_updateStepRange(){let e=this._getInput(se.END),r=this._getInput(se.START),i=e.value,o=r.value,a=r.value;e.min=this._min,r.max=this._max,e.step=this._step,r.step=this._step,this._platform.SAFARI&&(e.value=e.value,r.value=r.value),e.min=Math.max(this._min,r.value),r.max=Math.min(this._max,e.value),r._updateWidthInactive(),e._updateWidthInactive(),e.value<a?this._onTranslateXChangeBySideEffect(r,e):this._onTranslateXChangeBySideEffect(e,r),i!==e.value&&this._onValueChange(e),o!==r.value&&this._onValueChange(r)}_updateStepNonRange(){let e=this._getInput(se.END);if(e){let r=e.value;e.step=this._step,this._platform.SAFARI&&(e.value=e.value),e._updateThumbUIByValue(),r!==e.value&&this._onValueChange(e)}}displayWith=e=>`${e}`;_tickMarks=[];_noopAnimations=_t();_resizeObserver=null;_cachedWidth;_cachedLeft;_rippleRadius=24;startValueIndicatorText="";endValueIndicatorText="";_endThumbTransform;_startThumbTransform;_isRange=!1;_isRtl=gt(()=>this._dir?.valueSignal()==="rtl");_hasViewInitialized=!1;_tickMarkTrackWidth=0;_hasAnimation=!1;_resizeTimer=null;_platform=f(Ae);constructor(){f(yt).load(or);let e=this._isRtl();Xs(()=>{let r=this._isRtl();r!==e&&(e=r,this._isRange?this._onDirChangeRange():this._onDirChangeNonRange(),this._updateTickMarkUI())})}_knobRadius=8;_inputPadding;ngAfterViewInit(){this._platform.isBrowser&&this._updateDimensions();let e=this._getInput(se.END),r=this._getInput(se.START);this._isRange=!!e&&!!r,this._cdr.detectChanges();let i=this._getThumb(se.END);this._rippleRadius=i._ripple.radius,this._inputPadding=this._rippleRadius-this._knobRadius,this._isRange?this._initUIRange(e,r):this._initUINonRange(e),this._updateTrackUI(e),this._updateTickMarkUI(),this._updateTickMarkTrackUI(),this._observeHostResize(),this._cdr.detectChanges()}_initUINonRange(e){e.initProps(),e.initUI(),this._updateValueIndicatorUI(e),this._hasViewInitialized=!0,e._updateThumbUIByValue()}_initUIRange(e,r){e.initProps(),e.initUI(),r.initProps(),r.initUI(),e._updateMinMax(),r._updateMinMax(),e._updateStaticStyles(),r._updateStaticStyles(),this._updateValueIndicatorUIs(),this._hasViewInitialized=!0,e._updateThumbUIByValue(),r._updateThumbUIByValue()}ngOnDestroy(){this._resizeObserver?.disconnect(),this._resizeObserver=null}_onDirChangeRange(){let e=this._getInput(se.END),r=this._getInput(se.START);e._setIsLeftThumb(),r._setIsLeftThumb(),e.translateX=e._calcTranslateXByValue(),r.translateX=r._calcTranslateXByValue(),e._updateStaticStyles(),r._updateStaticStyles(),e._updateWidthInactive(),r._updateWidthInactive(),e._updateThumbUIByValue(),r._updateThumbUIByValue()}_onDirChangeNonRange(){this._getInput(se.END)._updateThumbUIByValue()}_observeHostResize(){typeof ResizeObserver>"u"||!ResizeObserver||this._ngZone.runOutsideAngular(()=>{this._resizeObserver=new ResizeObserver(()=>{this._isActive()||(this._resizeTimer&&clearTimeout(this._resizeTimer),this._onResize())}),this._resizeObserver.observe(this._elementRef.nativeElement)})}_isActive(){return this._getThumb(se.START)._isActive||this._getThumb(se.END)._isActive}_getValue(e=se.END){let r=this._getInput(e);return r?r.value:this.min}_skipUpdate(){return!!(this._getInput(se.START)?._skipUIUpdate||this._getInput(se.END)?._skipUIUpdate)}_updateDimensions(){this._cachedWidth=this._elementRef.nativeElement.offsetWidth,this._cachedLeft=this._elementRef.nativeElement.getBoundingClientRect().left}_setTrackActiveStyles(e){let r=this._trackActive.nativeElement.style;r.left=e.left,r.right=e.right,r.transformOrigin=e.transformOrigin,r.transform=e.transform}_calcTickMarkTransform(e){let r=e*(this._tickMarkTrackWidth/(this._tickMarks.length-1));return`translateX(${this._isRtl()?this._cachedWidth-6-r:r}px)`}_onTranslateXChange(e){this._hasViewInitialized&&(this._updateThumbUI(e),this._updateTrackUI(e),this._updateOverlappingThumbUI(e))}_onTranslateXChangeBySideEffect(e,r){this._hasViewInitialized&&(e._updateThumbUIByValue(),r._updateThumbUIByValue())}_onValueChange(e){this._hasViewInitialized&&(this._updateValueIndicatorUI(e),this._updateTickMarkUI(),this._cdr.detectChanges())}_onMinMaxOrStepChange(){this._hasViewInitialized&&(this._updateTickMarkUI(),this._updateTickMarkTrackUI(),this._cdr.markForCheck())}_onResize(){if(this._hasViewInitialized){if(this._updateDimensions(),this._isRange){let e=this._getInput(se.END),r=this._getInput(se.START);e._updateThumbUIByValue(),r._updateThumbUIByValue(),e._updateStaticStyles(),r._updateStaticStyles(),e._updateMinMax(),r._updateMinMax(),e._updateWidthInactive(),r._updateWidthInactive()}else{let e=this._getInput(se.END);e&&e._updateThumbUIByValue()}this._updateTickMarkUI(),this._updateTickMarkTrackUI(),this._cdr.detectChanges()}}_thumbsOverlap=!1;_areThumbsOverlapping(){let e=this._getInput(se.START),r=this._getInput(se.END);return!e||!r?!1:r.translateX-e.translateX<20}_updateOverlappingThumbClassNames(e){let r=e.getSibling(),i=this._getThumb(e.thumbPosition);this._getThumb(r.thumbPosition)._hostElement.classList.remove("mdc-slider__thumb--top"),i._hostElement.classList.toggle("mdc-slider__thumb--top",this._thumbsOverlap)}_updateOverlappingThumbUI(e){!this._isRange||this._skipUpdate()||this._thumbsOverlap!==this._areThumbsOverlapping()&&(this._thumbsOverlap=!this._thumbsOverlap,this._updateOverlappingThumbClassNames(e))}_updateThumbUI(e){if(this._skipUpdate())return;let r=this._getThumb(e.thumbPosition===se.END?se.END:se.START);r._hostElement.style.transform=`translateX(${e.translateX}px)`}_updateValueIndicatorUI(e){if(this._skipUpdate())return;let r=this.displayWith(e.value);if(this._hasViewInitialized?e._valuetext.set(r):e._hostElement.setAttribute("aria-valuetext",r),this.discrete){e.thumbPosition===se.START?this.startValueIndicatorText=r:this.endValueIndicatorText=r;let i=this._getThumb(e.thumbPosition);r.length<3?i._hostElement.classList.add("mdc-slider__thumb--short-value"):i._hostElement.classList.remove("mdc-slider__thumb--short-value")}}_updateValueIndicatorUIs(){let e=this._getInput(se.END),r=this._getInput(se.START);e&&this._updateValueIndicatorUI(e),r&&this._updateValueIndicatorUI(r)}_updateTickMarkTrackUI(){if(!this.showTickMarks||this._skipUpdate())return;let e=this._step&&this._step>0?this._step:1,i=(Math.floor(this.max/e)*e-this.min)/(this.max-this.min);this._tickMarkTrackWidth=(this._cachedWidth-6)*i}_updateTrackUI(e){this._skipUpdate()||(this._isRange?this._updateTrackUIRange(e):this._updateTrackUINonRange(e))}_updateTrackUIRange(e){let r=e.getSibling();if(!r||!this._cachedWidth)return;let i=Math.abs(r.translateX-e.translateX)/this._cachedWidth;e._isLeftThumb&&this._cachedWidth?this._setTrackActiveStyles({left:"auto",right:`${this._cachedWidth-r.translateX}px`,transformOrigin:"right",transform:`scaleX(${i})`}):this._setTrackActiveStyles({left:`${r.translateX}px`,right:"auto",transformOrigin:"left",transform:`scaleX(${i})`})}_updateTrackUINonRange(e){this._isRtl()?this._setTrackActiveStyles({left:"auto",right:"0px",transformOrigin:"right",transform:`scaleX(${1-e.fillPercentage})`}):this._setTrackActiveStyles({left:"0px",right:"auto",transformOrigin:"left",transform:`scaleX(${e.fillPercentage})`})}_updateTickMarkUI(){if(!this.showTickMarks||!this._cachedWidth||this.step===void 0||this.min===void 0||this.max===void 0)return;let e=this.step>0?this.step:1;this._isRange?this._updateTickMarkUIRange(e):this._updateTickMarkUINonRange(e)}_updateTickMarkUINonRange(e){let r=this._getValue(),i=Math.max(Math.round((r-this.min)/e),0)+1,o=Math.max(Math.round((this.max-r)/e),0)-1;this._isRtl()?i++:o++,this._tickMarks=Array(i).fill(Oa.ACTIVE).concat(Array(o).fill(Oa.INACTIVE))}_updateTickMarkUIRange(e){let r=this._getValue(),i=this._getValue(se.START),o=Math.max(Math.round((i-this.min)/e),0),a=Math.max(Math.round((r-i)/e)+1,0),s=Math.max(Math.round((this.max-r)/e),0);this._tickMarks=Array(o).fill(Oa.INACTIVE).concat(Array(a).fill(Oa.ACTIVE),Array(s).fill(Oa.INACTIVE))}_getInput(e){if(e===se.END&&this._input)return this._input;if(this._inputs?.length)return e===se.START?this._inputs.first:this._inputs.last}_getThumb(e){return e===se.END?this._thumbs?.last:this._thumbs?.first}_setTransition(e){this._hasAnimation=!this._platform.IOS&&e&&!this._noopAnimations,this._elementRef.nativeElement.classList.toggle("mat-mdc-slider-with-animation",this._hasAnimation)}_isCursorOnSliderThumb(e,r){let i=r.width/2,o=r.x+i,a=r.y+i,s=e.clientX-o,l=e.clientY-a;return Math.pow(s,2)+Math.pow(l,2)<Math.pow(i,2)}static \u0275fac=function(r){return new(r||t)};static \u0275cmp=(function(){let e=["trackActive"],r=["*"];function i(l,c){if(l&1&&ye(0,"div"),l&2){let d=c.$implicit,u=c.$index,p=z(3);Yt(d===0?"mdc-slider__tick-mark--active":"mdc-slider__tick-mark--inactive"),eo("transform",p._calcTickMarkTransform(u))}}function o(l,c){if(l&1&&er(0,i,1,4,"div",8,cg),l&2){let d=z(2);tr(d._tickMarks)}}function a(l,c){if(l&1&&(b(0,"div",6,1),B(2,o,2,0),h()),l&2){let d=z();_(2),U(d._cachedWidth?2:-1)}}function s(l,c){if(l&1&&ye(0,"mat-slider-visual-thumb",7),l&2){let d=z();he("discrete",d.discrete)("thumbPosition",1)("valueIndicatorText",d.startValueIndicatorText)}}return k({type:t,selectors:[["mat-slider"]],contentQueries:function(c,d,u){if(c&1&&Et(u,EE,5)(u,nP,4),c&2){let p;J(p=ee())&&(d._input=p.first),J(p=ee())&&(d._inputs=p)}},viewQuery:function(c,d){if(c&1&&Dt(e,5)(DE,5),c&2){let u;J(u=ee())&&(d._trackActive=u.first),J(u=ee())&&(d._thumbs=u)}},hostAttrs:[1,"mat-mdc-slider","mdc-slider"],hostVars:12,hostBindings:function(c,d){c&2&&(Yt("mat-"+(d.color||"primary")),ie("mdc-slider--range",d._isRange)("mdc-slider--disabled",d.disabled)("mdc-slider--discrete",d.discrete)("mdc-slider--tick-marks",d.showTickMarks)("_mat-animation-noopable",d._noopAnimations))},inputs:{disabled:[2,"disabled","disabled",T],discrete:[2,"discrete","discrete",T],showTickMarks:[2,"showTickMarks","showTickMarks",T],min:[2,"min","min",bt],color:"color",disableRipple:[2,"disableRipple","disableRipple",T],max:[2,"max","max",bt],step:[2,"step","step",bt],displayWith:"displayWith"},exportAs:["matSlider"],features:[_e([{provide:av,useExisting:t}])],ngContentSelectors:r,decls:9,vars:5,consts:[["trackActive",""],["tickMarkContainer",""],[1,"mdc-slider__track"],[1,"mdc-slider__track--inactive"],[1,"mdc-slider__track--active"],[1,"mdc-slider__track--active_fill"],[1,"mdc-slider__tick-marks"],[3,"discrete","thumbPosition","valueIndicatorText"],[3,"class","transform"]],template:function(c,d){c&1&&(De(),q(0),b(1,"div",2),ye(2,"div",3),b(3,"div",4),ye(4,"div",5,0),h(),B(6,a,3,1,"div",6),h(),B(7,s,1,3,"mat-slider-visual-thumb",7),ye(8,"mat-slider-visual-thumb",7)),c&2&&(_(6),U(d.showTickMarks?6:-1),_(),U(d._isRange?7:-1),_(),he("discrete",d.discrete)("thumbPosition",2)("valueIndicatorText",d.endValueIndicatorText))},dependencies:[rP],styles:[`.mdc-slider__track {
  position: absolute;
  top: 50%;
  transform: translateY(-50%);
  width: 100%;
  pointer-events: none;
  height: var(--%NS%mat-slider-inactive-track-height, 4px);
}

.mdc-slider__track--active,
.mdc-slider__track--inactive {
  display: flex;
  height: 100%;
  position: absolute;
  width: 100%;
}

.mdc-slider__track--active {
  overflow: hidden;
  border-radius: var(--%NS%mat-slider-active-track-shape, var(--%NS%mat-sys-corner-full));
  height: var(--%NS%mat-slider-active-track-height, 4px);
  top: calc((var(--%NS%mat-slider-inactive-track-height, 4px) - var(--%NS%mat-slider-active-track-height, 4px)) / 2);
}

.mdc-slider__track--active_fill {
  border-top-style: solid;
  box-sizing: border-box;
  height: 100%;
  width: 100%;
  position: relative;
  transform-origin: left;
  transition: transform 80ms ease;
  border-color: var(--%NS%mat-slider-active-track-color, var(--%NS%mat-sys-primary));
  border-top-width: var(--%NS%mat-slider-active-track-height, 4px);
}
.mdc-slider--disabled .mdc-slider__track--active_fill {
  border-color: var(--%NS%mat-slider-disabled-active-track-color, var(--%NS%mat-sys-on-surface));
}
[dir=rtl] .mdc-slider__track--active_fill {
  -webkit-transform-origin: right;
  transform-origin: right;
}

.mdc-slider__track--inactive {
  left: 0;
  top: 0;
  opacity: 0.24;
  background-color: var(--%NS%mat-slider-inactive-track-color, var(--%NS%mat-sys-surface-variant));
  height: var(--%NS%mat-slider-inactive-track-height, 4px);
  border-radius: var(--%NS%mat-slider-inactive-track-shape, var(--%NS%mat-sys-corner-full));
}
.mdc-slider--disabled .mdc-slider__track--inactive {
  background-color: var(--%NS%mat-slider-disabled-inactive-track-color, var(--%NS%mat-sys-on-surface));
  opacity: 0.24;
}
.mdc-slider__track--%NS%inactive::before {
  position: absolute;
  box-sizing: border-box;
  width: 100%;
  height: 100%;
  top: 0;
  left: 0;
  border: 1px solid transparent;
  border-radius: inherit;
  content: "";
  pointer-events: none;
}
@media (forced-colors: active) {
  .mdc-slider__track--%NS%inactive::before {
    border-color: CanvasText;
  }
}

.mdc-slider__value-indicator-container {
  bottom: 44px;
  left: 50%;
  pointer-events: none;
  position: absolute;
  transform: var(--%NS%mat-slider-value-indicator-container-transform, translateX(-50%) rotate(-45deg));
}
.mdc-slider__thumb--with-indicator .mdc-slider__value-indicator-container {
  pointer-events: auto;
}

.mdc-slider__value-indicator {
  display: flex;
  align-items: center;
  transform: scale(0);
  transform-origin: var(--%NS%mat-slider-value-indicator-transform-origin, 0 28px);
  transition: transform 100ms cubic-bezier(0.4, 0, 1, 1);
  word-break: normal;
  background-color: var(--%NS%mat-slider-label-container-color, var(--%NS%mat-sys-primary));
  color: var(--%NS%mat-slider-label-label-text-color, var(--%NS%mat-sys-on-primary));
  width: var(--%NS%mat-slider-value-indicator-width, 28px);
  height: var(--%NS%mat-slider-value-indicator-height, 28px);
  padding: var(--%NS%mat-slider-value-indicator-padding, 0);
  opacity: var(--%NS%mat-slider-value-indicator-opacity, 1);
  border-radius: var(--%NS%mat-slider-value-indicator-border-radius, 50% 50% 50% 0);
}
.mdc-slider__thumb--with-indicator .mdc-slider__value-indicator {
  transition: transform 100ms cubic-bezier(0, 0, 0.2, 1);
  transform: scale(1);
}
.mdc-slider__value-indicator::before {
  border-left: 6px solid transparent;
  border-right: 6px solid transparent;
  border-top: 6px solid;
  bottom: -5px;
  content: "";
  height: 0;
  left: 50%;
  position: absolute;
  transform: translateX(-50%);
  width: 0;
  display: var(--%NS%mat-slider-value-indicator-caret-display, none);
  border-top-color: var(--%NS%mat-slider-label-container-color, var(--%NS%mat-sys-primary));
}
.mdc-slider__value-indicator::after {
  position: absolute;
  box-sizing: border-box;
  width: 100%;
  height: 100%;
  top: 0;
  left: 0;
  border: 1px solid transparent;
  border-radius: inherit;
  content: "";
  pointer-events: none;
}
@media (forced-colors: active) {
  .mdc-slider__value-indicator::after {
    border-color: CanvasText;
  }
}

.mdc-slider__value-indicator-text {
  text-align: center;
  width: var(--%NS%mat-slider-value-indicator-width, 28px);
  transform: var(--%NS%mat-slider-value-indicator-text-transform, rotate(45deg));
  font-family: var(--%NS%mat-slider-label-label-text-font, var(--%NS%mat-sys-label-medium-font));
  font-size: var(--%NS%mat-slider-label-label-text-size, var(--%NS%mat-sys-label-medium-size));
  font-weight: var(--%NS%mat-slider-label-label-text-weight, var(--%NS%mat-sys-label-medium-weight));
  line-height: var(--%NS%mat-slider-label-label-text-line-height, var(--%NS%mat-sys-label-medium-line-height));
  letter-spacing: var(--%NS%mat-slider-label-label-text-tracking, var(--%NS%mat-sys-label-medium-tracking));
}

.mdc-slider__thumb {
  -webkit-user-select: none;
  user-select: none;
  display: flex;
  left: -24px;
  outline: none;
  position: absolute;
  height: 48px;
  width: 48px;
  pointer-events: none;
}
.mdc-slider--discrete .mdc-slider__thumb {
  transition: transform 80ms ease;
}
.mdc-slider--disabled .mdc-slider__thumb {
  pointer-events: none;
}

.mdc-slider__thumb--top {
  z-index: 1;
}

.mdc-slider__thumb-knob {
  position: absolute;
  box-sizing: border-box;
  left: 50%;
  top: 50%;
  transform: translate(-50%, -50%);
  border-style: solid;
  width: var(--%NS%mat-slider-handle-width, 20px);
  height: var(--%NS%mat-slider-handle-height, 20px);
  border-width: calc(var(--%NS%mat-slider-handle-height, 20px) / 2) calc(var(--%NS%mat-slider-handle-width, 20px) / 2);
  box-shadow: var(--%NS%mat-slider-handle-elevation, var(--%NS%mat-sys-level1));
  background-color: var(--%NS%mat-slider-handle-color, var(--%NS%mat-sys-primary));
  border-color: var(--%NS%mat-slider-handle-color, var(--%NS%mat-sys-primary));
  border-radius: var(--%NS%mat-slider-handle-shape, var(--%NS%mat-sys-corner-full));
}
.mdc-slider__thumb:hover .mdc-slider__thumb-knob {
  background-color: var(--%NS%mat-slider-hover-handle-color, var(--%NS%mat-sys-primary));
  border-color: var(--%NS%mat-slider-hover-handle-color, var(--%NS%mat-sys-primary));
}
.mdc-slider__thumb--focused .mdc-slider__thumb-knob {
  background-color: var(--%NS%mat-slider-focus-handle-color, var(--%NS%mat-sys-primary));
  border-color: var(--%NS%mat-slider-focus-handle-color, var(--%NS%mat-sys-primary));
}
.mdc-slider--disabled .mdc-slider__thumb-knob {
  background-color: var(--%NS%mat-slider-disabled-handle-color, var(--%NS%mat-sys-on-surface));
  border-color: var(--%NS%mat-slider-disabled-handle-color, var(--%NS%mat-sys-on-surface));
}
.mdc-slider__thumb--top .mdc-slider__thumb-knob, .mdc-slider__thumb--top.mdc-slider__thumb:hover .mdc-slider__thumb-knob, .mdc-slider__thumb--top.mdc-slider__thumb--focused .mdc-slider__thumb-knob {
  border: solid 1px #fff;
  box-sizing: content-box;
  border-color: var(--%NS%mat-slider-with-overlap-handle-outline-color, var(--%NS%mat-sys-on-primary));
  border-width: var(--%NS%mat-slider-with-overlap-handle-outline-width, 1px);
}

.mdc-slider__tick-marks {
  align-items: center;
  box-sizing: border-box;
  display: flex;
  height: 100%;
  justify-content: space-between;
  padding: 0 1px;
  position: absolute;
  width: 100%;
}

.mdc-slider__tick-mark--active,
.mdc-slider__tick-mark--inactive {
  width: var(--%NS%mat-slider-with-tick-marks-container-size, 2px);
  height: var(--%NS%mat-slider-with-tick-marks-container-size, 2px);
  border-radius: var(--%NS%mat-slider-with-tick-marks-container-shape, var(--%NS%mat-sys-corner-full));
}

.mdc-slider__tick-mark--inactive {
  opacity: var(--%NS%mat-slider-with-tick-marks-inactive-container-opacity, 0.38);
  background-color: var(--%NS%mat-slider-with-tick-marks-inactive-container-color, var(--%NS%mat-sys-on-surface-variant));
}
.mdc-slider--disabled .mdc-slider__tick-mark--inactive {
  opacity: var(--%NS%mat-slider-with-tick-marks-inactive-container-opacity, 0.38);
  background-color: var(--%NS%mat-slider-with-tick-marks-disabled-container-color, var(--%NS%mat-sys-on-surface));
}

.mdc-slider__tick-mark--active {
  opacity: var(--%NS%mat-slider-with-tick-marks-active-container-opacity, 0.38);
  background-color: var(--%NS%mat-slider-with-tick-marks-active-container-color, var(--%NS%mat-sys-on-primary));
}

.mdc-slider__input {
  cursor: pointer;
  left: 2px;
  margin: 0;
  height: 44px;
  opacity: 0;
  position: absolute;
  top: 2px;
  width: 44px;
  box-sizing: content-box;
}
.mdc-slider__input.mat-mdc-slider-input-no-pointer-events {
  pointer-events: none;
}
.mdc-slider__input.mat-slider__right-input {
  left: auto;
  right: 0;
}

.mat-mdc-slider {
  display: inline-block;
  box-sizing: border-box;
  outline: none;
  vertical-align: middle;
  cursor: pointer;
  height: 48px;
  margin: 0 8px;
  position: relative;
  touch-action: pan-y;
  width: auto;
  min-width: 112px;
  -webkit-tap-highlight-color: transparent;
}
.mat-mdc-slider.mdc-slider--disabled {
  cursor: auto;
  opacity: 0.38;
}
.mat-mdc-slider.mdc-slider--disabled .mdc-slider__input {
  cursor: auto;
}
.mat-mdc-slider .mdc-slider__thumb,
.mat-mdc-slider .mdc-slider__track--active_fill {
  transition-duration: 0ms;
}
.mat-mdc-slider.mat-mdc-slider-with-animation .mdc-slider__thumb,
.mat-mdc-slider.mat-mdc-slider-with-animation .mdc-slider__track--active_fill {
  transition-duration: 80ms;
}
.mat-mdc-slider.mdc-slider--discrete .mdc-slider__thumb,
.mat-mdc-slider.mdc-slider--discrete .mdc-slider__track--active_fill {
  transition-duration: 0ms;
}
.mat-mdc-slider.mat-mdc-slider-with-animation .mdc-slider__thumb,
.mat-mdc-slider.mat-mdc-slider-with-animation .mdc-slider__track--active_fill {
  transition-duration: 80ms;
}
.mat-mdc-slider .mat-ripple .mat-ripple-element {
  background-color: var(--%NS%mat-slider-ripple-color, var(--%NS%mat-sys-primary));
}
.mat-mdc-slider .mat-ripple .mat-mdc-slider-hover-ripple {
  background-color: var(--%NS%mat-slider-hover-state-layer-color, color-mix(in srgb, var(--%NS%mat-sys-primary) 5%, transparent));
}
.mat-mdc-slider .mat-ripple .mat-mdc-slider-focus-ripple,
.mat-mdc-slider .mat-ripple .mat-mdc-slider-active-ripple {
  background-color: var(--%NS%mat-slider-focus-state-layer-color, color-mix(in srgb, var(--%NS%mat-sys-primary) 20%, transparent));
}
.mat-mdc-slider._mat-animation-noopable.mdc-slider--discrete .mdc-slider__thumb, .mat-mdc-slider._mat-animation-noopable.mdc-slider--discrete .mdc-slider__track--active_fill,
.mat-mdc-slider._mat-animation-noopable .mdc-slider__value-indicator {
  transition: none;
}
.mat-mdc-slider .mat-focus-indicator::before {
  border-radius: 50%;
}

.mdc-slider__thumb--focused .mat-focus-indicator::before {
  content: "";
}
`],encapsulation:2})})()}return t})();var iP={provide:yo,useExisting:at(()=>sv),multi:!0};var sv=(()=>{class t{_ngZone=f(A);_elementRef=f(V);_cdr=f(Ve);_slider=f(av);_platform=f(Ae);_listenerCleanups;get value(){return bt(this._hostElement.value,0)}set value(e){e===null&&(e=this._getDefaultValue()),e=isNaN(e)?0:e;let r=e+"";if(!this._hasSetInitialValue){this._initialValue=r;return}this._isActive||this._setValue(r)}_setValue(e){this._hostElement.value=e,this._updateThumbUIByValue(),this._slider._onValueChange(this),this._cdr.detectChanges(),this._slider._cdr.markForCheck()}valueChange=new F;dragStart=new F;dragEnd=new F;get translateX(){return this._slider.min>=this._slider.max?(this._translateX=this._tickMarkOffset,this._translateX):(this._translateX===void 0&&(this._translateX=this._calcTranslateXByValue()),this._translateX)}set translateX(e){this._translateX=e}_translateX;thumbPosition=se.END;get min(){return bt(this._hostElement.min,0)}set min(e){this._hostElement.min=e+"",this._cdr.detectChanges()}get max(){return bt(this._hostElement.max,0)}set max(e){this._hostElement.max=e+"",this._cdr.detectChanges()}get step(){return bt(this._hostElement.step,0)}set step(e){this._hostElement.step=e+"",this._cdr.detectChanges()}get disabled(){return T(this._hostElement.disabled)}set disabled(e){this._hostElement.disabled=e,this._cdr.detectChanges(),this._slider.disabled!==this.disabled&&(this._slider.disabled=this.disabled)}get percentage(){return this._slider.min>=this._slider.max?this._slider._isRtl()?1:0:(this.value-this._slider.min)/(this._slider.max-this._slider.min)}get fillPercentage(){return this._slider._cachedWidth?this._translateX===0?0:this.translateX/this._slider._cachedWidth:this._slider._isRtl()?1:0}_hostElement=this._elementRef.nativeElement;_valuetext=Z("");_knobRadius=8;_tickMarkOffset=3;_isActive=!1;_isFocused=!1;_setIsFocused(e){this._isFocused=e}_hasSetInitialValue=!1;_initialValue;_formControl;_destroyed=new D;_skipUIUpdate=!1;_onChangeFn;_onTouchedFn=()=>{};_isControlInitialized=!1;constructor(){let e=f(Te);this._ngZone.runOutsideAngular(()=>{this._listenerCleanups=[e.listen(this._hostElement,"pointerdown",this._onPointerDown.bind(this)),e.listen(this._hostElement,"pointermove",this._onPointerMove.bind(this)),e.listen(this._hostElement,"pointerup",this._onPointerUp.bind(this))]})}ngOnDestroy(){this._listenerCleanups.forEach(e=>e()),this._destroyed.next(),this._destroyed.complete(),this.dragStart.complete(),this.dragEnd.complete()}initProps(){this._updateWidthInactive(),this.disabled!==this._slider.disabled&&(this._slider.disabled=!0),this.step=this._slider.step,this.min=this._slider.min,this.max=this._slider.max,this._initValue()}initUI(){this._updateThumbUIByValue()}_initValue(){this._hasSetInitialValue=!0,this._initialValue===void 0?this.value=this._getDefaultValue():(this._hostElement.value=this._initialValue,this._updateThumbUIByValue(),this._slider._onValueChange(this),this._cdr.detectChanges())}_getDefaultValue(){return this.min}_onBlur(){this._setIsFocused(!1),this._onTouchedFn()}_onFocus(){this._slider._setTransition(!1),this._slider._updateTrackUI(this),this._setIsFocused(!0)}_onChange(){this.valueChange.emit(this.value),this._isActive&&this._updateThumbUIByValue({withAnimation:!0})}_onInput(){this._onChangeFn?.(this.value),(this._slider.step||!this._isActive)&&this._updateThumbUIByValue({withAnimation:!this._isActive}),this._slider._onValueChange(this)}_onNgControlValueChange(){(!this._isActive||!this._isFocused)&&(this._slider._onValueChange(this),this._updateThumbUIByValue()),this._slider.disabled=this._formControl.disabled}_onPointerDown(e){if(!(this.disabled||e.button!==0)){if(this._platform.IOS){let r=this._slider._isCursorOnSliderThumb(e,this._slider._getThumb(this.thumbPosition)._hostElement.getBoundingClientRect());this._isActive=r,this._updateWidthActive(),this._slider._updateDimensions();return}this._isActive=!0,this._setIsFocused(!0),this._updateWidthActive(),this._slider._updateDimensions(),this._slider.step||this._updateThumbUIByPointerEvent(e,{withAnimation:!0}),this.disabled||(this._handleValueCorrection(e),this.dragStart.emit({source:this,parent:this._slider,value:this.value}))}}_handleValueCorrection(e){this._skipUIUpdate=!0,setTimeout(()=>{this._skipUIUpdate=!1,this._fixValue(e)},0)}_fixValue(e){let r=e.clientX-this._slider._cachedLeft,i=this._slider._cachedWidth,o=this._slider.step===0?1:this._slider.step,a=Math.floor((this._slider.max-this._slider.min)/o),s=this._slider._isRtl()?1-r/i:r/i,c=Math.round(s*a)/a*(this._slider.max-this._slider.min)+this._slider.min,d=Math.round(c/o)*o,u=this.value;if(d===u){this._slider._onValueChange(this),this._slider.step>0?this._updateThumbUIByValue():this._updateThumbUIByPointerEvent(e,{withAnimation:this._slider._hasAnimation});return}this.value=d,this.valueChange.emit(this.value),this._onChangeFn?.(this.value),this._slider._onValueChange(this),this._slider.step>0?this._updateThumbUIByValue():this._updateThumbUIByPointerEvent(e,{withAnimation:this._slider._hasAnimation})}_onPointerMove(e){!this._slider.step&&this._isActive&&this._updateThumbUIByPointerEvent(e)}_onPointerUp(){this._isActive&&(this._isActive=!1,this._platform.SAFARI&&this._setIsFocused(!1),this.dragEnd.emit({source:this,parent:this._slider,value:this.value}),setTimeout(()=>this._updateWidthInactive(),this._platform.IOS?10:0))}_clamp(e){let r=this._tickMarkOffset,i=this._slider._cachedWidth-this._tickMarkOffset;return Math.max(Math.min(e,i),r)}_calcTranslateXByValue(){return this._slider._isRtl()?(1-this.percentage)*(this._slider._cachedWidth-this._tickMarkOffset*2)+this._tickMarkOffset:this.percentage*(this._slider._cachedWidth-this._tickMarkOffset*2)+this._tickMarkOffset}_calcTranslateXByPointerEvent(e){return e.clientX-this._slider._cachedLeft}_updateWidthActive(){}_updateWidthInactive(){this._hostElement.style.padding=`0 ${this._slider._inputPadding}px`,this._hostElement.style.width=`calc(100% + ${this._slider._inputPadding-this._tickMarkOffset*2}px)`,this._hostElement.style.left=`-${this._slider._rippleRadius-this._tickMarkOffset}px`}_updateThumbUIByValue(e){this.translateX=this._clamp(this._calcTranslateXByValue()),this._updateThumbUI(e)}_updateThumbUIByPointerEvent(e,r){this.translateX=this._clamp(this._calcTranslateXByPointerEvent(e)),this._updateThumbUI(r)}_updateThumbUI(e){this._slider._setTransition(!!e?.withAnimation),this._slider._onTranslateXChange(this)}writeValue(e){(this._isControlInitialized||e!==null)&&(this.value=e)}registerOnChange(e){this._onChangeFn=e,this._isControlInitialized=!0}registerOnTouched(e){this._onTouchedFn=e}setDisabledState(e){this.disabled=e}focus(){this._hostElement.focus()}blur(){this._hostElement.blur()}static \u0275fac=function(r){return new(r||t)};static \u0275dir=I({type:t,selectors:[["input","matSliderThumb",""]],hostAttrs:["type","range",1,"mdc-slider__input"],hostVars:1,hostBindings:function(r,i){r&1&&ge("change",function(){return i._onChange()})("input",function(){return i._onInput()})("blur",function(){return i._onBlur()})("focus",function(){return i._onFocus()}),r&2&&ve("aria-valuetext",i._valuetext())},inputs:{value:[2,"value","value",bt]},outputs:{valueChange:"valueChange",dragStart:"dragStart",dragEnd:"dragEnd"},exportAs:["matSliderThumb"],features:[_e([iP,{provide:EE,useExisting:t}])]})}return t})();var ME=(()=>{class t{static \u0275fac=function(r){return new(r||t)};static \u0275mod=j({type:t});static \u0275inj=L({imports:[Ma,xe]})}return t})();var Fa=class{question;value;feedbackText;constructor(n,e=3){this.question=n,this.value=e,this.feedbackText="",this.setFeedback(this.value)}setFeedback(n){this.value=n,n<=1?this.feedbackText="Eritt\xE4in huono":n===2?this.feedbackText="Huono":n===3?this.feedbackText="Keskinkertainen":n===4?this.feedbackText="Hyv\xE4":this.feedbackText="Eritt\xE4in hyv\xE4"}};var aP=(t,n)=>n.question;function sP(t,n){if(t&1){let e=qt();b(0,"div",3)(1,"h5"),x(2),h(),b(3,"div",4)(4,"mat-slider",5)(5,"input",6),ge("valueChange",function(i){let o=qe(e).$implicit,a=z();return Ye(a.onSliderChange(o,i))}),h()(),b(6,"span",7),x(7),h()()()}if(t&2){let e=n.$implicit;_(2),Bt(e.question),_(3),he("value",e.value),_(2),cu("",e.feedbackText," (",e.value,"/5)")}}var Of=class t{questions=[new Fa("Miten menee?"),new Fa("Miten hyvin osaat t\xE4m\xE4n kurssin sis\xE4ll\xF6n?"),new Fa("Miten arvioit omaa ty\xF6t\xE4si?")];onSliderChange(n,e){n.setFeedback(e)}static \u0275fac=function(e){return new(e||t)};static \u0275cmp=k({type:t,selectors:[["app-feedback"]],decls:8,vars:0,consts:[[1,"feedback-container"],[1,"feedback-card"],[1,"mt-3"],[1,"question-block","mb-4"],[1,"slider-row"],["min","1","max","5","step","1","discrete",""],["matSliderThumb","",3,"valueChange","value"],[1,"feedback-badge"]],template:function(e,r){e&1&&(b(0,"div",0)(1,"mat-card",1)(2,"mat-card-header")(3,"mat-card-title"),x(4,"Anna palautetta"),h()(),b(5,"mat-card-content",2),er(6,sP,8,4,"div",3,aP),h()()()),e&2&&(_(6),tr(r.questions))},dependencies:[Jt,ME,IE,sv,hi,ui,mi,pi,fi],styles:[".feedback-container[_ngcontent-%COMP%]{display:flex;justify-content:center;margin-top:40px}.feedback-card[_ngcontent-%COMP%]{width:100%;max-width:600px;padding:16px}.question-block[_ngcontent-%COMP%]{border-bottom:1px solid #eee;padding-bottom:16px}.slider-row[_ngcontent-%COMP%]{display:flex;align-items:center;gap:20px}mat-slider[_ngcontent-%COMP%]{flex-grow:1}.feedback-badge[_ngcontent-%COMP%]{font-weight:700;min-width:160px;text-align:right;color:#3f51b5}"]})};var NE=Symbol("FIELD_TREE");var TE=Symbol("IS_ASYNC_VALIDATION_RESOURCE"),kE=class{reducer;create;brand;[TE];constructor(n,e){this.reducer=n,this.create=e}};function Yl(t){return typeof t=="function"&&t[NE]===!0}var Pa=new v("");var lv=class{_box;_destroyed=new D;_resizeSubject=new D;_resizeObserver;_elementObservables=new Map;constructor(n){this._box=n,typeof ResizeObserver<"u"&&(this._resizeObserver=new ResizeObserver(e=>this._resizeSubject.next(e)))}observe(n){return this._elementObservables.has(n)||this._elementObservables.set(n,new ne(e=>{let r=this._resizeSubject.subscribe(e);return this._resizeObserver?.observe(n,{box:this._box}),()=>{this._resizeObserver?.unobserve(n),r.unsubscribe(),this._elementObservables.delete(n)}}).pipe(ce(e=>e.filter(r=>r.target===n)),we(e=>e.length>0),Uc({bufferSize:1,refCount:!0}),pt(this._destroyed))),this._elementObservables.get(n)}destroy(){this._destroyed.next(),this._destroyed.complete(),this._resizeSubject.complete(),this._elementObservables.clear()}},AE=(()=>{class t{_cleanupErrorListener;_observers=new Map;_ngZone=f(A);constructor(){typeof ResizeObserver<"u"}ngOnDestroy(){for(let[,e]of this._observers)e.destroy();this._observers.clear(),this._cleanupErrorListener?.()}observe(e,r){let i=r?.box||"content-box";return this._observers.has(i)||this._observers.set(i,new lv(i)),this._observers.get(i).observe(e)}static \u0275fac=function(r){return new(r||t)};static \u0275prov=M({token:t,factory:t.\u0275fac})}return t})();var jr=(()=>{class t{static \u0275fac=function(r){return new(r||t)};static \u0275dir=I({type:t,selectors:[["mat-label"]]})}return t})(),jE=new v("MatError"),Kl=(()=>{class t{id=f(tt).getId("mat-mdc-error-");static \u0275fac=function(r){return new(r||t)};static \u0275dir=I({type:t,selectors:[["mat-error"],["","matError",""]],hostAttrs:[1,"mat-mdc-form-field-error","mat-mdc-form-field-bottom-align"],hostVars:1,hostBindings:function(r,i){r&2&&Vn("id",i.id)},inputs:{id:"id"},features:[_e([{provide:jE,useExisting:t}])]})}return t})(),cv=(()=>{class t{align="start";id=f(tt).getId("mat-mdc-hint-");static \u0275fac=function(r){return new(r||t)};static \u0275dir=I({type:t,selectors:[["mat-hint"]],hostAttrs:[1,"mat-mdc-form-field-hint","mat-mdc-form-field-bottom-align"],hostVars:4,hostBindings:function(r,i){r&2&&(Vn("id",i.id),ve("align",null),ie("mat-mdc-form-field-hint-end",i.align==="end"))},inputs:{align:"align",id:"id"}})}return t})(),lP=new v("MatPrefix");var cP=new v("MatSuffix");var BE=new v("FloatingLabelParent"),RE=(()=>{class t{_elementRef=f(V);get floating(){return this._floating}set floating(e){this._floating=e,this.monitorResize&&this._handleResize()}_floating=!1;get monitorResize(){return this._monitorResize}set monitorResize(e){this._monitorResize=e,this._monitorResize?this._subscribeToResize():this._resizeSubscription.unsubscribe()}_monitorResize=!1;_resizeObserver=f(AE);_ngZone=f(A);_parent=f(BE);_resizeSubscription=new be;ngOnDestroy(){this._resizeSubscription.unsubscribe()}getWidth(){return dP(this._elementRef.nativeElement)}get element(){return this._elementRef.nativeElement}_handleResize(){setTimeout(()=>this._parent._handleLabelResized())}_subscribeToResize(){this._resizeSubscription.unsubscribe(),this._ngZone.runOutsideAngular(()=>{this._resizeSubscription=this._resizeObserver.observe(this._elementRef.nativeElement,{box:"border-box"}).subscribe(()=>this._handleResize())})}static \u0275fac=function(r){return new(r||t)};static \u0275dir=I({type:t,selectors:[["label","matFormFieldFloatingLabel",""]],hostAttrs:[1,"mdc-floating-label","mat-mdc-floating-label"],hostVars:2,hostBindings:function(r,i){r&2&&ie("mdc-floating-label--float-above",i.floating)},inputs:{floating:"floating",monitorResize:"monitorResize"}})}return t})();function dP(t){let n=t;if(n.offsetParent!==null)return n.scrollWidth;let e=n.cloneNode(!0);e.style.setProperty("position","absolute"),e.style.setProperty("transform","translate(-9999px, -9999px)"),document.documentElement.appendChild(e);let r=e.scrollWidth;return e.remove(),r}var OE="mdc-line-ripple--active",Ff="mdc-line-ripple--deactivating",FE=(()=>{class t{_elementRef=f(V);_cleanupTransitionEnd;constructor(){let e=f(A),r=f(Te);e.runOutsideAngular(()=>{this._cleanupTransitionEnd=r.listen(this._elementRef.nativeElement,"transitionend",this._handleTransitionEnd)})}activate(){let e=this._elementRef.nativeElement.classList;e.remove(Ff),e.add(OE)}deactivate(){this._elementRef.nativeElement.classList.add(Ff)}_handleTransitionEnd=e=>{let r=this._elementRef.nativeElement.classList,i=r.contains(Ff);e.propertyName==="opacity"&&i&&r.remove(OE,Ff)};ngOnDestroy(){this._cleanupTransitionEnd()}static \u0275fac=function(r){return new(r||t)};static \u0275dir=I({type:t,selectors:[["div","matFormFieldLineRipple",""]],hostAttrs:[1,"mdc-line-ripple"]})}return t})(),PE=(()=>{class t{_elementRef=f(V);_ngZone=f(A);open=!1;_notch;ngAfterViewInit(){let e=this._elementRef.nativeElement,r=e.querySelector(".mdc-floating-label");r?(e.classList.add("mdc-notched-outline--upgraded"),typeof requestAnimationFrame=="function"&&(r.style.transitionDuration="0s",this._ngZone.runOutsideAngular(()=>{requestAnimationFrame(()=>r.style.transitionDuration="")}))):e.classList.add("mdc-notched-outline--no-label")}_setNotchWidth(e){let r=this._notch.nativeElement;!this.open||!e?r.style.width="":r.style.width=`calc(${e}px * var(--mat-mdc-form-field-floating-label-scale, 0.75) + 9px)`}_setMaxWidth(e){this._notch.nativeElement.style.setProperty("--mat-form-field-notch-max-width",`calc(100% - ${e}px)`)}static \u0275fac=function(r){return new(r||t)};static \u0275cmp=(function(){let e=["notch"];return k({type:t,selectors:[["div","matFormFieldNotchedOutline",""]],viewQuery:function(o,a){if(o&1&&Dt(e,5),o&2){let s;J(s=ee())&&(a._notch=s.first)}},hostAttrs:[1,"mdc-notched-outline"],hostVars:2,hostBindings:function(o,a){o&2&&ie("mdc-notched-outline--notched",a.open)},inputs:{open:[0,"matFormFieldNotchedOutlineOpen","open"]},ngContentSelectors:["*"],decls:5,vars:0,consts:[["notch",""],[1,"mat-mdc-notch-piece","mdc-notched-outline__leading"],[1,"mat-mdc-notch-piece","mdc-notched-outline__notch"],[1,"mat-mdc-notch-piece","mdc-notched-outline__trailing"]],template:function(o,a){o&1&&(De(),wn(0,"div",1),We(1,"div",2,0),q(3),Ke(),wn(4,"div",3))},encapsulation:2})})()}return t})(),Zl=(()=>{class t{id;ngField=null;ngControl=null;focused=!1;empty=!1;shouldLabelFloat=!1;required=!1;disabled=!1;errorState=!1;controlType;autofilled;userAriaDescribedBy;disableAutomaticLabeling;describedByIds;stateChanges=null;value;static \u0275fac=function(r){return new(r||t)};static \u0275dir=I({type:t})}return t})();var Xl=new v("MatFormField"),uP=new v("MAT_FORM_FIELD_DEFAULT_OPTIONS"),LE="fill",fP="auto",VE="fixed",mP="translateY(-50%)",vi=(()=>{class t{_elementRef=f(V);_changeDetectorRef=f(Ve);_platform=f(Ae);_idGenerator=f(tt);_ngZone=f(A);_defaults=f(uP,{optional:!0});_currentDirection;_unwrapMaybeSignal(e){return At(e)?e():e}_textField;_iconPrefixContainer;_textPrefixContainer;_iconSuffixContainer;_textSuffixContainer;_floatingLabel;_notchedOutline;_lineRipple;_iconPrefixContainerSignal=Zs("iconPrefixContainer");_textPrefixContainerSignal=Zs("textPrefixContainer");_iconSuffixContainerSignal=Zs("iconSuffixContainer");_textSuffixContainerSignal=Zs("textSuffixContainer");_prefixSuffixContainers=gt(()=>[this._iconPrefixContainerSignal(),this._textPrefixContainerSignal(),this._iconSuffixContainerSignal(),this._textSuffixContainerSignal()].map(e=>e?.nativeElement).filter(e=>e!==void 0));_formFieldControl;_prefixChildren;_suffixChildren;_errorChildren;_hintChildren;_labelChild=bC(jr);get hideRequiredMarker(){return this._hideRequiredMarker}set hideRequiredMarker(e){this._hideRequiredMarker=Ia(e)}_hideRequiredMarker=!1;color="primary";get floatLabel(){return this._floatLabel||this._defaults?.floatLabel||fP}set floatLabel(e){e!==this._floatLabel&&(this._floatLabel=e,this._changeDetectorRef.markForCheck())}_floatLabel;get appearance(){return this._appearanceSignal()}set appearance(e){let r=e||this._defaults?.appearance||LE;this._appearanceSignal.set(r)}_appearanceSignal=Z(LE);get subscriptSizing(){return this._subscriptSizing||this._defaults?.subscriptSizing||VE}set subscriptSizing(e){this._subscriptSizing=e||this._defaults?.subscriptSizing||VE}_subscriptSizing=null;get hintLabel(){return this._hintLabel}set hintLabel(e){this._hintLabel=e,this._processHints()}_hintLabel="";_hasIconPrefix=!1;_hasTextPrefix=!1;_hasIconSuffix=!1;_hasTextSuffix=!1;_labelId=this._idGenerator.getId("mat-mdc-form-field-label-");_hintLabelId=this._idGenerator.getId("mat-mdc-hint-");_describedByIds;get _control(){return this._explicitFormFieldControl||this._formFieldControl}set _control(e){this._explicitFormFieldControl=e}_destroyed=new D;_isFocused=null;_explicitFormFieldControl;_previousControl=null;_previousControlValidatorFn=null;_stateChanges;_valueChanges;_describedByChanges;_outlineLabelOffsetResizeObserver=null;_animationsDisabled=_t();constructor(){let e=this._defaults,r=f(kn);e&&(e.appearance&&(this.appearance=e.appearance),this._hideRequiredMarker=!!e?.hideRequiredMarker,e.color&&(this.color=e.color)),on(()=>this._currentDirection=r.valueSignal()),this._syncOutlineLabelOffset()}ngAfterViewInit(){this._updateFocusState(),this._animationsDisabled||this._ngZone.runOutsideAngular(()=>{setTimeout(()=>{this._elementRef.nativeElement.classList.add("mat-form-field-animations-enabled")},300)}),this._changeDetectorRef.detectChanges()}ngAfterContentInit(){this._assertFormFieldControl(),this._initializeSubscript(),this._initializePrefixAndSuffix()}ngAfterContentChecked(){this._assertFormFieldControl(),this._control!==this._previousControl&&(this._initializeControl(this._previousControl),this._control.ngControl&&this._control.ngControl.control&&(this._previousControlValidatorFn=Yl(this._control.ngField)?null:this._control.ngControl.control.validator),this._previousControl=this._control,this._changeDetectorRef.markForCheck()),this._control.ngControl&&this._control.ngControl.control&&!Yl(this._control.ngField)&&this._control.ngControl.control.validator!==this._previousControlValidatorFn&&this._changeDetectorRef.markForCheck()}ngOnDestroy(){this._outlineLabelOffsetResizeObserver?.disconnect(),this._stateChanges?.unsubscribe(),this._valueChanges?.unsubscribe(),this._describedByChanges?.unsubscribe(),this._destroyed.next(),this._destroyed.complete()}getLabelId=gt(()=>this._hasFloatingLabel()?this._labelId:null);getConnectedOverlayOrigin(){return this._textField||this._elementRef}_animateAndLockLabel(){this._hasFloatingLabel()&&(this.floatLabel="always")}_initializeControl(e){let r=this._control,i="mat-mdc-form-field-type-";e&&this._elementRef.nativeElement.classList.remove(i+e.controlType),r.controlType&&this._elementRef.nativeElement.classList.add(i+r.controlType),this._stateChanges?.unsubscribe(),this._stateChanges=r.stateChanges?.subscribe(()=>{this._updateFocusState(),this._changeDetectorRef.markForCheck()}),this._describedByChanges?.unsubscribe(),this._describedByChanges=r.stateChanges?.pipe(gn([void 0,void 0]),ce(()=>[this._unwrapMaybeSignal(r.errorState),r.userAriaDescribedBy]),Bc(),we(([[o,a],[s,l]])=>o!==s||a!==l)).subscribe(()=>this._syncDescribedByIds()),this._valueChanges?.unsubscribe(),r.ngControl&&r.ngControl.valueChanges&&!Yl(r.ngField)&&(this._valueChanges=r.ngControl.valueChanges.pipe(pt(this._destroyed)).subscribe(()=>this._changeDetectorRef.markForCheck()))}_checkPrefixAndSuffixTypes(){this._hasIconPrefix=!!this._prefixChildren.find(e=>!e._isText),this._hasTextPrefix=!!this._prefixChildren.find(e=>e._isText),this._hasIconSuffix=!!this._suffixChildren.find(e=>!e._isText),this._hasTextSuffix=!!this._suffixChildren.find(e=>e._isText)}_initializePrefixAndSuffix(){this._checkPrefixAndSuffixTypes(),fr(this._prefixChildren.changes,this._suffixChildren.changes).subscribe(()=>{this._checkPrefixAndSuffixTypes(),this._changeDetectorRef.markForCheck()})}_initializeSubscript(){this._hintChildren.changes.subscribe(()=>{this._processHints(),this._changeDetectorRef.markForCheck()}),this._errorChildren.changes.subscribe(()=>{this._syncDescribedByIds(),this._changeDetectorRef.markForCheck()}),this._validateHints(),this._syncDescribedByIds()}_assertFormFieldControl(){this._control}_updateFocusState(){let e=this._unwrapMaybeSignal(this._control.focused);e&&!this._isFocused?(this._isFocused=!0,this._lineRipple?.activate()):!e&&(this._isFocused||this._isFocused===null)&&(this._isFocused=!1,this._lineRipple?.deactivate()),this._elementRef.nativeElement.classList.toggle("mat-focused",e),this._textField?.nativeElement.classList.toggle("mdc-text-field--focused",e)}_syncOutlineLabelOffset(){Xs({earlyRead:()=>{if(this._appearanceSignal()!=="outline")return this._outlineLabelOffsetResizeObserver?.disconnect(),null;if(globalThis.ResizeObserver){this._outlineLabelOffsetResizeObserver||=new globalThis.ResizeObserver(()=>{this._writeOutlinedLabelStyles(this._getOutlinedLabelOffset())});for(let e of this._prefixSuffixContainers())this._outlineLabelOffsetResizeObserver.observe(e,{box:"border-box"})}return this._getOutlinedLabelOffset()},write:e=>this._writeOutlinedLabelStyles(e())})}_shouldAlwaysFloat(){return this.floatLabel==="always"}_hasOutline(){return this.appearance==="outline"}_forceDisplayInfixLabel(){return!this._platform.isBrowser&&this._prefixChildren.length&&!this._shouldLabelFloat()}_hasFloatingLabel=gt(()=>!!this._labelChild());_shouldLabelFloat(){return this._hasFloatingLabel()?this._shouldAlwaysFloat()||this._unwrapMaybeSignal(this._control.shouldLabelFloat):!1}_shouldForward(e){let r=this._control?.ngField||this._control?.ngControl;if(!r)return!1;if(Yl(r)){let i=r();return e==="valid"?i.valid():e==="dirty"?i.dirty():e==="touched"?i.touched():e==="pending"?i.pending():e==="untouched"?!i.touched():e==="pristine"?!i.dirty():e==="invalid"?!i.valid():!1}else{let i=r;return e==="valid"?i.valid:e==="dirty"?i.dirty:e==="touched"?i.touched:e==="pending"?i.pending:e==="untouched"?i.untouched:e==="pristine"?i.pristine:e==="invalid"?i.invalid:!1}}_getSubscriptMessageType(){return this._errorChildren&&this._errorChildren.length>0&&this._unwrapMaybeSignal(this._control.errorState)?"error":"hint"}_handleLabelResized(){this._refreshOutlineNotchWidth()}_refreshOutlineNotchWidth(){!this._hasOutline()||!this._floatingLabel||!this._shouldLabelFloat()?this._notchedOutline?._setNotchWidth(0):this._notchedOutline?._setNotchWidth(this._floatingLabel.getWidth())}_processHints(){this._validateHints(),this._syncDescribedByIds()}_validateHints(){this._hintChildren}_syncDescribedByIds(){if(this._control){let e=[];if(this._control.userAriaDescribedBy&&typeof this._control.userAriaDescribedBy=="string"&&e.push(...this._control.userAriaDescribedBy.split(" ")),this._getSubscriptMessageType()==="hint"){let o=this._hintChildren?this._hintChildren.find(s=>s.align==="start"):null,a=this._hintChildren?this._hintChildren.find(s=>s.align==="end"):null;o?e.push(o.id):this._hintLabel&&e.push(this._hintLabelId),a&&e.push(a.id)}else this._errorChildren&&e.push(...this._errorChildren.map(o=>o.id));let r=this._control.describedByIds,i;if(r){let o=this._describedByIds||e;i=e.concat(r.filter(a=>a&&!o.includes(a)))}else i=e;this._control.setDescribedByIds(i),this._describedByIds=e}}_getOutlinedLabelOffset(){if(!this._hasOutline()||!this._floatingLabel)return null;if(!this._iconPrefixContainer&&!this._textPrefixContainer)return["",null];if(!this._isAttachedToDom())return null;let e=this._iconPrefixContainer?.nativeElement,r=this._textPrefixContainer?.nativeElement,i=this._iconSuffixContainer?.nativeElement,o=this._textSuffixContainer?.nativeElement,a=e?.getBoundingClientRect().width??0,s=r?.getBoundingClientRect().width??0,l=i?.getBoundingClientRect().width??0,c=o?.getBoundingClientRect().width??0,d=this._currentDirection==="rtl"?"-1":"1",u=`${a+s}px`,m=`calc(${d} * (${u} + var(--mat-mdc-form-field-label-offset-x, 0px)))`,g=`var(--mat-mdc-form-field-label-transform, ${mP} translateX(${m}))`,C=a+s+l+c;return[g,C]}_writeOutlinedLabelStyles(e){if(e!==null){let[r,i]=e;this._floatingLabel&&(this._floatingLabel.element.style.transform=r),i!==null&&this._notchedOutline?._setMaxWidth(i)}}_isAttachedToDom(){let e=this._elementRef.nativeElement;if(e.getRootNode){let r=e.getRootNode();return r&&r!==e}return document.documentElement.contains(e)}static \u0275fac=function(r){return new(r||t)};static \u0275cmp=(function(){let e=["iconPrefixContainer"],r=["textPrefixContainer"],i=["iconSuffixContainer"],o=["textSuffixContainer"],a=["textField"],s=["*",[["mat-label"]],[["","matPrefix",""],["","matIconPrefix",""]],[["","matTextPrefix",""]],[["","matTextSuffix",""]],[["","matSuffix",""],["","matIconSuffix",""]],[["mat-error"],["","matError",""]],[["mat-hint",3,"align","end"]],[["mat-hint","align","end"]]],l=["*","mat-label","[matPrefix], [matIconPrefix]","[matTextPrefix]","[matTextSuffix]","[matSuffix], [matIconSuffix]","mat-error, [matError]","mat-hint:not([align='end'])","mat-hint[align='end']"];function c(le,Ee){le&1&&ye(0,"span",21)}function d(le,Ee){if(le&1&&(b(0,"label",20),q(1,1),B(2,c,1,0,"span",21),h()),le&2){let w=z(2);he("floating",w._shouldLabelFloat())("monitorResize",w._hasOutline())("id",w._labelId),ve("for",w._control.disableAutomaticLabeling?null:w._control.id),_(2),U(!w.hideRequiredMarker&&w._unwrapMaybeSignal(w._control.required)?2:-1)}}function u(le,Ee){if(le&1&&B(0,d,3,5,"label",20),le&2){let w=z();U(w._hasFloatingLabel()?0:-1)}}function p(le,Ee){le&1&&ye(0,"div",7)}function m(le,Ee){}function g(le,Ee){if(le&1&&cn(0,m,0,0,"ng-template",13),le&2){z(2);let w=mt(1);he("ngTemplateOutlet",w)}}function C(le,Ee){if(le&1&&(b(0,"div",9),B(1,g,1,1,null,13),h()),le&2){let w=z();he("matFormFieldNotchedOutlineOpen",w._shouldLabelFloat()),_(),U(w._forceDisplayInfixLabel()?-1:1)}}function E(le,Ee){le&1&&(b(0,"div",10,2),q(2,2),h())}function Y(le,Ee){le&1&&(b(0,"div",11,3),q(2,3),h())}function oe(le,Ee){}function nt(le,Ee){if(le&1&&cn(0,oe,0,0,"ng-template",13),le&2){z();let w=mt(1);he("ngTemplateOutlet",w)}}function yi(le,Ee){le&1&&(b(0,"div",14,4),q(2,4),h())}function Hn(le,Ee){le&1&&(b(0,"div",15,5),q(2,5),h())}function _i(le,Ee){le&1&&ye(0,"div",16)}function xi(le,Ee){le&1&&(b(0,"div",18),q(1,6),h())}function Ur(le,Ee){if(le&1&&(b(0,"mat-hint",22),x(1),h()),le&2){let w=z(2);he("id",w._hintLabelId),_(),Bt(w.hintLabel)}}function zn(le,Ee){if(le&1&&(b(0,"div",19),B(1,Ur,2,2,"mat-hint",22),q(2,7),ye(3,"div",23),q(4,8),h()),le&2){let w=z();_(),U(w.hintLabel?1:-1)}}return k({type:t,selectors:[["mat-form-field"]],contentQueries:function(Ee,w,Me){if(Ee&1&&(au(Me,w._labelChild,jr,5),Et(Me,Zl,5)(Me,lP,5)(Me,cP,5)(Me,jE,5)(Me,cv,5)),Ee&2){lu();let Lt;J(Lt=ee())&&(w._formFieldControl=Lt.first),J(Lt=ee())&&(w._prefixChildren=Lt),J(Lt=ee())&&(w._suffixChildren=Lt),J(Lt=ee())&&(w._errorChildren=Lt),J(Lt=ee())&&(w._hintChildren=Lt)}},viewQuery:function(Ee,w){if(Ee&1&&(su(w._iconPrefixContainerSignal,e,5)(w._textPrefixContainerSignal,r,5)(w._iconSuffixContainerSignal,i,5)(w._textSuffixContainerSignal,o,5),Dt(a,5)(e,5)(r,5)(i,5)(o,5)(RE,5)(PE,5)(FE,5)),Ee&2){lu(4);let Me;J(Me=ee())&&(w._textField=Me.first),J(Me=ee())&&(w._iconPrefixContainer=Me.first),J(Me=ee())&&(w._textPrefixContainer=Me.first),J(Me=ee())&&(w._iconSuffixContainer=Me.first),J(Me=ee())&&(w._textSuffixContainer=Me.first),J(Me=ee())&&(w._floatingLabel=Me.first),J(Me=ee())&&(w._notchedOutline=Me.first),J(Me=ee())&&(w._lineRipple=Me.first)}},hostAttrs:[1,"mat-mdc-form-field"],hostVars:38,hostBindings:function(Ee,w){Ee&2&&ie("mat-mdc-form-field-label-always-float",w._shouldAlwaysFloat())("mat-mdc-form-field-has-icon-prefix",w._hasIconPrefix)("mat-mdc-form-field-has-icon-suffix",w._hasIconSuffix)("mat-form-field-invalid",w._unwrapMaybeSignal(w._control.errorState))("mat-form-field-disabled",w._unwrapMaybeSignal(w._control.disabled))("mat-form-field-autofilled",w._unwrapMaybeSignal(w._control.autofilled))("mat-form-field-appearance-fill",w.appearance=="fill")("mat-form-field-appearance-outline",w.appearance=="outline")("mat-form-field-hide-placeholder",w._hasFloatingLabel()&&!w._shouldLabelFloat())("mat-primary",w.color!=="accent"&&w.color!=="warn")("mat-accent",w.color==="accent")("mat-warn",w.color==="warn")("ng-untouched",w._shouldForward("untouched"))("ng-touched",w._shouldForward("touched"))("ng-pristine",w._shouldForward("pristine"))("ng-dirty",w._shouldForward("dirty"))("ng-valid",w._shouldForward("valid"))("ng-invalid",w._shouldForward("invalid"))("ng-pending",w._shouldForward("pending"))},inputs:{hideRequiredMarker:"hideRequiredMarker",color:"color",floatLabel:"floatLabel",appearance:"appearance",subscriptSizing:"subscriptSizing",hintLabel:"hintLabel"},exportAs:["matFormField"],features:[_e([{provide:Xl,useExisting:t},{provide:BE,useExisting:t}])],ngContentSelectors:l,decls:18,vars:21,consts:[["labelTemplate",""],["textField",""],["iconPrefixContainer",""],["textPrefixContainer",""],["textSuffixContainer",""],["iconSuffixContainer",""],[1,"mat-mdc-text-field-wrapper","mdc-text-field",3,"click"],[1,"mat-mdc-form-field-focus-overlay"],[1,"mat-mdc-form-field-flex"],["matFormFieldNotchedOutline","",3,"matFormFieldNotchedOutlineOpen"],[1,"mat-mdc-form-field-icon-prefix"],[1,"mat-mdc-form-field-text-prefix"],[1,"mat-mdc-form-field-infix"],[3,"ngTemplateOutlet"],[1,"mat-mdc-form-field-text-suffix"],[1,"mat-mdc-form-field-icon-suffix"],["matFormFieldLineRipple",""],["aria-atomic","true","aria-live","polite",1,"mat-mdc-form-field-subscript-wrapper","mat-mdc-form-field-bottom-align"],[1,"mat-mdc-form-field-error-wrapper"],[1,"mat-mdc-form-field-hint-wrapper"],["matFormFieldFloatingLabel","",3,"floating","monitorResize","id"],["aria-hidden","true",1,"mat-mdc-form-field-required-marker","mdc-floating-label--required"],[3,"id"],[1,"mat-mdc-form-field-hint-spacer"]],template:function(Ee,w){if(Ee&1&&(De(s),cn(0,u,1,1,"ng-template",null,0,qs),b(2,"div",6,1),ge("click",function(Lt){return w._control.onContainerClick(Lt)}),B(4,p,1,0,"div",7),b(5,"div",8),B(6,C,2,2,"div",9),B(7,E,3,0,"div",10),B(8,Y,3,0,"div",11),b(9,"div",12),B(10,nt,1,1,null,13),q(11),h(),B(12,yi,3,0,"div",14),B(13,Hn,3,0,"div",15),h(),B(14,_i,1,0,"div",16),h(),b(15,"div",17),B(16,xi,2,0,"div",18)(17,zn,5,1,"div",19),h()),Ee&2){let Me,Lt=w._unwrapMaybeSignal(w._control.disabled);_(2),ie("mdc-text-field--filled",!w._hasOutline())("mdc-text-field--outlined",w._hasOutline())("mdc-text-field--no-label",!w._hasFloatingLabel())("mdc-text-field--disabled",Lt)("mdc-text-field--invalid",w._unwrapMaybeSignal(w._control.errorState)),_(2),U(!w._hasOutline()&&!Lt?4:-1),_(2),U(w._hasOutline()?6:-1),_(),U(w._hasIconPrefix?7:-1),_(),U(w._hasTextPrefix?8:-1),_(2),U(!w._hasOutline()||w._forceDisplayInfixLabel()?10:-1),_(2),U(w._hasTextSuffix?12:-1),_(),U(w._hasIconSuffix?13:-1),_(),U(w._hasOutline()?-1:14),_(),ie("mat-mdc-form-field-subscript-dynamic-size",w.subscriptSizing==="dynamic");let BD=w._getSubscriptMessageType();_(),U((Me=BD)==="error"?16:Me==="hint"?17:-1)}},dependencies:[RE,PE,Eg,FE,cv],styles:[`.mdc-text-field {
  display: inline-flex;
  align-items: baseline;
  padding: 0 16px;
  position: relative;
  box-sizing: border-box;
  overflow: hidden;
  will-change: opacity, transform, color;
  border-top-left-radius: 4px;
  border-top-right-radius: 4px;
  border-bottom-right-radius: 0;
  border-bottom-left-radius: 0;
}

.mdc-text-field__input {
  width: 100%;
  min-width: 0;
  border: none;
  border-radius: 0;
  background: none;
  padding: 0;
  -moz-appearance: none;
  -webkit-appearance: none;
  height: 28px;
}
.mdc-text-field__input::-webkit-calendar-picker-indicator, .mdc-text-field__input::-webkit-search-cancel-button {
  display: none;
}
.mdc-text-field__input::-ms-clear {
  display: none;
}
.mdc-text-field__input:focus {
  outline: none;
}
.mdc-text-field__input:invalid {
  box-shadow: none;
}
.mdc-text-field__input::placeholder {
  opacity: 0;
}
.mdc-text-field__input::-moz-placeholder {
  opacity: 0;
}
.mdc-text-field__input::-webkit-input-placeholder {
  opacity: 0;
}
.mdc-text-field__input:-ms-input-placeholder {
  opacity: 0;
}
.mdc-text-field--no-label .mdc-text-field__input::placeholder, .mdc-text-field--focused .mdc-text-field__input::placeholder {
  opacity: 1;
}
.mdc-text-field--no-label .mdc-text-field__input::-moz-placeholder, .mdc-text-field--focused .mdc-text-field__input::-moz-placeholder {
  opacity: 1;
}
.mdc-text-field--no-label .mdc-text-field__input::-webkit-input-placeholder, .mdc-text-field--focused .mdc-text-field__input::-webkit-input-placeholder {
  opacity: 1;
}
.mdc-text-field--no-label .mdc-text-field__input:-ms-input-placeholder, .mdc-text-field--focused .mdc-text-field__input:-ms-input-placeholder {
  opacity: 1;
}
.mdc-text-field--%NS%disabled:not(.mdc-text-field--no-label) .mdc-text-field__input.mat-mdc-input-disabled-interactive::placeholder {
  opacity: 0;
}
.mdc-text-field--%NS%disabled:not(.mdc-text-field--no-label) .mdc-text-field__input.mat-mdc-input-disabled-interactive::-moz-placeholder {
  opacity: 0;
}
.mdc-text-field--%NS%disabled:not(.mdc-text-field--no-label) .mdc-text-field__input.mat-mdc-input-disabled-interactive::-webkit-input-placeholder {
  opacity: 0;
}
.mdc-text-field--%NS%disabled:not(.mdc-text-field--no-label) .mdc-text-field__input.mat-mdc-input-disabled-interactive:-ms-input-placeholder {
  opacity: 0;
}
.mdc-text-field--outlined .mdc-text-field__input, .mdc-text-field--filled.mdc-text-field--no-label .mdc-text-field__input {
  height: 100%;
}
.mdc-text-field--outlined .mdc-text-field__input {
  display: flex;
  border: none !important;
  background-color: transparent;
}
.mdc-text-field--disabled .mdc-text-field__input {
  pointer-events: auto;
}
.mdc-text-field--%NS%filled:not(.mdc-text-field--disabled) .mdc-text-field__input {
  color: var(--%NS%mat-form-field-filled-input-text-color, var(--%NS%mat-sys-on-surface));
  caret-color: var(--%NS%mat-form-field-filled-caret-color, var(--%NS%mat-sys-primary));
}
.mdc-text-field--%NS%filled:not(.mdc-text-field--disabled) .mdc-text-field__input::placeholder {
  color: var(--%NS%mat-form-field-filled-input-text-placeholder-color, var(--%NS%mat-sys-on-surface-variant));
}
.mdc-text-field--%NS%filled:not(.mdc-text-field--disabled) .mdc-text-field__input::-moz-placeholder {
  color: var(--%NS%mat-form-field-filled-input-text-placeholder-color, var(--%NS%mat-sys-on-surface-variant));
}
.mdc-text-field--%NS%filled:not(.mdc-text-field--disabled) .mdc-text-field__input::-webkit-input-placeholder {
  color: var(--%NS%mat-form-field-filled-input-text-placeholder-color, var(--%NS%mat-sys-on-surface-variant));
}
.mdc-text-field--%NS%filled:not(.mdc-text-field--disabled) .mdc-text-field__input:-ms-input-placeholder {
  color: var(--%NS%mat-form-field-filled-input-text-placeholder-color, var(--%NS%mat-sys-on-surface-variant));
}
.mdc-text-field--%NS%outlined:not(.mdc-text-field--disabled) .mdc-text-field__input {
  color: var(--%NS%mat-form-field-outlined-input-text-color, var(--%NS%mat-sys-on-surface));
  caret-color: var(--%NS%mat-form-field-outlined-caret-color, var(--%NS%mat-sys-primary));
}
.mdc-text-field--%NS%outlined:not(.mdc-text-field--disabled) .mdc-text-field__input::placeholder {
  color: var(--%NS%mat-form-field-outlined-input-text-placeholder-color, var(--%NS%mat-sys-on-surface-variant));
}
.mdc-text-field--%NS%outlined:not(.mdc-text-field--disabled) .mdc-text-field__input::-moz-placeholder {
  color: var(--%NS%mat-form-field-outlined-input-text-placeholder-color, var(--%NS%mat-sys-on-surface-variant));
}
.mdc-text-field--%NS%outlined:not(.mdc-text-field--disabled) .mdc-text-field__input::-webkit-input-placeholder {
  color: var(--%NS%mat-form-field-outlined-input-text-placeholder-color, var(--%NS%mat-sys-on-surface-variant));
}
.mdc-text-field--%NS%outlined:not(.mdc-text-field--disabled) .mdc-text-field__input:-ms-input-placeholder {
  color: var(--%NS%mat-form-field-outlined-input-text-placeholder-color, var(--%NS%mat-sys-on-surface-variant));
}
.mdc-text-field--filled.mdc-text-field--%NS%invalid:not(.mdc-text-field--disabled) .mdc-text-field__input {
  caret-color: var(--%NS%mat-form-field-filled-error-caret-color, var(--%NS%mat-sys-error));
}
.mdc-text-field--outlined.mdc-text-field--%NS%invalid:not(.mdc-text-field--disabled) .mdc-text-field__input {
  caret-color: var(--%NS%mat-form-field-outlined-error-caret-color, var(--%NS%mat-sys-error));
}
.mdc-text-field--filled.mdc-text-field--disabled .mdc-text-field__input {
  color: var(--%NS%mat-form-field-filled-disabled-input-text-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 38%, transparent));
}
.mdc-text-field--outlined.mdc-text-field--disabled .mdc-text-field__input {
  color: var(--%NS%mat-form-field-outlined-disabled-input-text-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 38%, transparent));
}
@media (forced-colors: active) {
  .mdc-text-field--disabled .mdc-text-field__input {
    background-color: Window;
  }
}

.mdc-text-field--filled {
  height: 56px;
  border-bottom-right-radius: 0;
  border-bottom-left-radius: 0;
  border-top-left-radius: var(--%NS%mat-form-field-filled-container-shape, var(--%NS%mat-sys-corner-extra-small));
  border-top-right-radius: var(--%NS%mat-form-field-filled-container-shape, var(--%NS%mat-sys-corner-extra-small));
}
.mdc-text-field--%NS%filled:not(.mdc-text-field--disabled) {
  background-color: var(--%NS%mat-form-field-filled-container-color, var(--%NS%mat-sys-surface-variant));
}
.mdc-text-field--filled.mdc-text-field--disabled {
  background-color: var(--%NS%mat-form-field-filled-disabled-container-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 4%, transparent));
}

.mdc-text-field--outlined {
  height: 56px;
  overflow: visible;
  padding-right: max(16px, var(--%NS%mat-form-field-outlined-container-shape, var(--%NS%mat-sys-corner-extra-small)));
  padding-left: max(16px, var(--%NS%mat-form-field-outlined-container-shape, var(--%NS%mat-sys-corner-extra-small)) + 4px);
}
[dir=rtl] .mdc-text-field--outlined {
  padding-right: max(16px, var(--%NS%mat-form-field-outlined-container-shape, var(--%NS%mat-sys-corner-extra-small)) + 4px);
  padding-left: max(16px, var(--%NS%mat-form-field-outlined-container-shape, var(--%NS%mat-sys-corner-extra-small)));
}

.mdc-floating-label {
  position: absolute;
  left: 0;
  transform-origin: left top;
  line-height: 1.15rem;
  text-align: left;
  text-overflow: ellipsis;
  white-space: nowrap;
  cursor: text;
  overflow: hidden;
  will-change: transform;
}
[dir=rtl] .mdc-floating-label {
  right: 0;
  left: auto;
  transform-origin: right top;
  text-align: right;
}
.mdc-text-field .mdc-floating-label {
  top: 50%;
  transform: translateY(-50%);
  pointer-events: none;
}
.mdc-notched-outline .mdc-floating-label {
  display: inline-block;
  position: relative;
  max-width: 100%;
}
.mdc-text-field--outlined .mdc-floating-label {
  left: 4px;
  right: auto;
}
[dir=rtl] .mdc-text-field--outlined .mdc-floating-label {
  left: auto;
  right: 4px;
}
.mdc-text-field--filled .mdc-floating-label {
  left: 16px;
  right: auto;
}
[dir=rtl] .mdc-text-field--filled .mdc-floating-label {
  left: auto;
  right: 16px;
}
.mdc-text-field--disabled .mdc-floating-label {
  cursor: default;
}
@media (forced-colors: active) {
  .mdc-text-field--disabled .mdc-floating-label {
    z-index: 1;
  }
}
.mdc-text-field--filled.mdc-text-field--no-label .mdc-floating-label {
  display: none;
}
.mdc-text-field--%NS%filled:not(.mdc-text-field--disabled) .mdc-floating-label {
  color: var(--%NS%mat-form-field-filled-label-text-color, var(--%NS%mat-sys-on-surface-variant));
}
.mdc-text-field--%NS%filled:not(.mdc-text-field--disabled).mdc-text-field--focused .mdc-floating-label {
  color: var(--%NS%mat-form-field-filled-focus-label-text-color, var(--%NS%mat-sys-primary));
}
.mdc-text-field--%NS%filled:not(.mdc-text-field--disabled):not(.mdc-text-field--focused):hover .mdc-floating-label {
  color: var(--%NS%mat-form-field-filled-hover-label-text-color, var(--%NS%mat-sys-on-surface-variant));
}
.mdc-text-field--filled.mdc-text-field--disabled .mdc-floating-label {
  color: var(--%NS%mat-form-field-filled-disabled-label-text-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 38%, transparent));
}
.mdc-text-field--%NS%filled:not(.mdc-text-field--disabled).mdc-text-field--invalid .mdc-floating-label {
  color: var(--%NS%mat-form-field-filled-error-label-text-color, var(--%NS%mat-sys-error));
}
.mdc-text-field--%NS%filled:not(.mdc-text-field--disabled).mdc-text-field--invalid.mdc-text-field--focused .mdc-floating-label {
  color: var(--%NS%mat-form-field-filled-error-focus-label-text-color, var(--%NS%mat-sys-error));
}
.mdc-text-field--%NS%filled:not(.mdc-text-field--disabled).mdc-text-field--%NS%invalid:not(.mdc-text-field--disabled):hover .mdc-floating-label {
  color: var(--%NS%mat-form-field-filled-error-hover-label-text-color, var(--%NS%mat-sys-on-error-container));
}
.mdc-text-field--filled .mdc-floating-label {
  font-family: var(--%NS%mat-form-field-filled-label-text-font, var(--%NS%mat-sys-body-large-font));
  font-size: var(--%NS%mat-form-field-filled-label-text-size, var(--%NS%mat-sys-body-large-size));
  font-weight: var(--%NS%mat-form-field-filled-label-text-weight, var(--%NS%mat-sys-body-large-weight));
  letter-spacing: var(--%NS%mat-form-field-filled-label-text-tracking, var(--%NS%mat-sys-body-large-tracking));
}
.mdc-text-field--%NS%outlined:not(.mdc-text-field--disabled) .mdc-floating-label {
  color: var(--%NS%mat-form-field-outlined-label-text-color, var(--%NS%mat-sys-on-surface-variant));
}
.mdc-text-field--%NS%outlined:not(.mdc-text-field--disabled).mdc-text-field--focused .mdc-floating-label {
  color: var(--%NS%mat-form-field-outlined-focus-label-text-color, var(--%NS%mat-sys-primary));
}
.mdc-text-field--%NS%outlined:not(.mdc-text-field--disabled):not(.mdc-text-field--focused):hover .mdc-floating-label {
  color: var(--%NS%mat-form-field-outlined-hover-label-text-color, var(--%NS%mat-sys-on-surface));
}
.mdc-text-field--outlined.mdc-text-field--disabled .mdc-floating-label {
  color: var(--%NS%mat-form-field-outlined-disabled-label-text-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 38%, transparent));
}
.mdc-text-field--%NS%outlined:not(.mdc-text-field--disabled).mdc-text-field--invalid .mdc-floating-label {
  color: var(--%NS%mat-form-field-outlined-error-label-text-color, var(--%NS%mat-sys-error));
}
.mdc-text-field--%NS%outlined:not(.mdc-text-field--disabled).mdc-text-field--invalid.mdc-text-field--focused .mdc-floating-label {
  color: var(--%NS%mat-form-field-outlined-error-focus-label-text-color, var(--%NS%mat-sys-error));
}
.mdc-text-field--%NS%outlined:not(.mdc-text-field--disabled).mdc-text-field--%NS%invalid:not(.mdc-text-field--disabled):hover .mdc-floating-label {
  color: var(--%NS%mat-form-field-outlined-error-hover-label-text-color, var(--%NS%mat-sys-on-error-container));
}
.mdc-text-field--outlined .mdc-floating-label {
  font-family: var(--%NS%mat-form-field-outlined-label-text-font, var(--%NS%mat-sys-body-large-font));
  font-size: var(--%NS%mat-form-field-outlined-label-text-size, var(--%NS%mat-sys-body-large-size));
  font-weight: var(--%NS%mat-form-field-outlined-label-text-weight, var(--%NS%mat-sys-body-large-weight));
  letter-spacing: var(--%NS%mat-form-field-outlined-label-text-tracking, var(--%NS%mat-sys-body-large-tracking));
}

.mdc-floating-label--float-above {
  cursor: auto;
  transform: translateY(-106%) scale(0.75);
}
.mdc-text-field--filled .mdc-floating-label--float-above {
  transform: translateY(-106%) scale(0.75);
}
.mdc-text-field--outlined .mdc-floating-label--float-above {
  transform: translateY(-37.25px) scale(1);
  font-size: 0.75rem;
}
.mdc-notched-outline .mdc-floating-label--float-above {
  text-overflow: clip;
}
.mdc-notched-outline--upgraded .mdc-floating-label--float-above {
  max-width: 133.3333333333%;
}
.mdc-text-field--outlined.mdc-notched-outline--upgraded .mdc-floating-label--float-above, .mdc-text-field--outlined .mdc-notched-outline--upgraded .mdc-floating-label--float-above {
  transform: translateY(-34.75px) scale(0.75);
}
.mdc-text-field--outlined.mdc-notched-outline--upgraded .mdc-floating-label--float-above, .mdc-text-field--outlined .mdc-notched-outline--upgraded .mdc-floating-label--float-above {
  font-size: 1rem;
}

.mdc-floating-label--%NS%required:not(.mdc-floating-label--hide-required-marker)::after {
  margin-left: 1px;
  margin-right: 0;
  content: "*";
}
[dir=rtl] .mdc-floating-label--%NS%required:not(.mdc-floating-label--hide-required-marker)::after {
  margin-left: 0;
  margin-right: 1px;
}

.mdc-notched-outline {
  display: flex;
  position: absolute;
  top: 0;
  right: 0;
  left: 0;
  box-sizing: border-box;
  width: 100%;
  max-width: 100%;
  height: 100%;
  text-align: left;
  pointer-events: none;
}
[dir=rtl] .mdc-notched-outline {
  text-align: right;
}
.mdc-text-field--outlined .mdc-notched-outline {
  z-index: 1;
}

.mat-mdc-notch-piece {
  box-sizing: border-box;
  height: 100%;
  pointer-events: none;
  border: none;
  border-top: 1px solid;
  border-bottom: 1px solid;
}
.mdc-text-field--focused .mat-mdc-notch-piece {
  border-width: 2px;
}
.mdc-text-field--%NS%outlined:not(.mdc-text-field--disabled) .mat-mdc-notch-piece {
  border-color: var(--%NS%mat-form-field-outlined-outline-color, var(--%NS%mat-sys-outline));
  border-width: var(--%NS%mat-form-field-outlined-outline-width, 1px);
}
.mdc-text-field--%NS%outlined:not(.mdc-text-field--disabled):not(.mdc-text-field--focused):hover .mat-mdc-notch-piece {
  border-color: var(--%NS%mat-form-field-outlined-hover-outline-color, var(--%NS%mat-sys-on-surface));
}
.mdc-text-field--%NS%outlined:not(.mdc-text-field--disabled).mdc-text-field--focused .mat-mdc-notch-piece {
  border-color: var(--%NS%mat-form-field-outlined-focus-outline-color, var(--%NS%mat-sys-primary));
}
.mdc-text-field--outlined.mdc-text-field--disabled .mat-mdc-notch-piece {
  border-color: var(--%NS%mat-form-field-outlined-disabled-outline-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 12%, transparent));
}
.mdc-text-field--%NS%outlined:not(.mdc-text-field--disabled).mdc-text-field--invalid .mat-mdc-notch-piece {
  border-color: var(--%NS%mat-form-field-outlined-error-outline-color, var(--%NS%mat-sys-error));
}
.mdc-text-field--%NS%outlined:not(.mdc-text-field--disabled).mdc-text-field--%NS%invalid:not(.mdc-text-field--focused):hover .mdc-notched-outline .mat-mdc-notch-piece {
  border-color: var(--%NS%mat-form-field-outlined-error-hover-outline-color, var(--%NS%mat-sys-on-error-container));
}
.mdc-text-field--%NS%outlined:not(.mdc-text-field--disabled).mdc-text-field--invalid.mdc-text-field--focused .mat-mdc-notch-piece {
  border-color: var(--%NS%mat-form-field-outlined-error-focus-outline-color, var(--%NS%mat-sys-error));
}
.mdc-text-field--%NS%outlined:not(.mdc-text-field--disabled).mdc-text-field--focused .mdc-notched-outline .mat-mdc-notch-piece {
  border-width: var(--%NS%mat-form-field-outlined-focus-outline-width, 2px);
}

.mdc-notched-outline__leading {
  border-left: 1px solid;
  border-right: none;
  border-top-right-radius: 0;
  border-bottom-right-radius: 0;
  border-top-left-radius: var(--%NS%mat-form-field-outlined-container-shape, var(--%NS%mat-sys-corner-extra-small));
  border-bottom-left-radius: var(--%NS%mat-form-field-outlined-container-shape, var(--%NS%mat-sys-corner-extra-small));
}
.mdc-text-field--outlined .mdc-notched-outline .mdc-notched-outline__leading {
  width: max(12px, var(--%NS%mat-form-field-outlined-container-shape, var(--%NS%mat-sys-corner-extra-small)));
}
[dir=rtl] .mdc-notched-outline__leading {
  border-left: none;
  border-right: 1px solid;
  border-bottom-left-radius: 0;
  border-top-left-radius: 0;
  border-top-right-radius: var(--%NS%mat-form-field-outlined-container-shape, var(--%NS%mat-sys-corner-extra-small));
  border-bottom-right-radius: var(--%NS%mat-form-field-outlined-container-shape, var(--%NS%mat-sys-corner-extra-small));
}

.mdc-notched-outline__trailing {
  flex-grow: 1;
  border-left: none;
  border-right: 1px solid;
  border-top-left-radius: 0;
  border-bottom-left-radius: 0;
  border-top-right-radius: var(--%NS%mat-form-field-outlined-container-shape, var(--%NS%mat-sys-corner-extra-small));
  border-bottom-right-radius: var(--%NS%mat-form-field-outlined-container-shape, var(--%NS%mat-sys-corner-extra-small));
}
[dir=rtl] .mdc-notched-outline__trailing {
  border-left: 1px solid;
  border-right: none;
  border-top-right-radius: 0;
  border-bottom-right-radius: 0;
  border-top-left-radius: var(--%NS%mat-form-field-outlined-container-shape, var(--%NS%mat-sys-corner-extra-small));
  border-bottom-left-radius: var(--%NS%mat-form-field-outlined-container-shape, var(--%NS%mat-sys-corner-extra-small));
}

.mdc-notched-outline__notch {
  flex: 0 0 auto;
  width: auto;
}
.mdc-text-field--outlined .mdc-notched-outline .mdc-notched-outline__notch {
  max-width: min(var(--%NS%mat-form-field-notch-max-width, 100%), calc(100% - max(12px, var(--%NS%mat-form-field-outlined-container-shape, var(--%NS%mat-sys-corner-extra-small))) * 2));
}
.mdc-text-field--outlined .mdc-notched-outline--notched .mdc-notched-outline__notch {
  max-width: min(100%, calc(100% - max(12px, var(--%NS%mat-form-field-outlined-container-shape, var(--%NS%mat-sys-corner-extra-small))) * 2));
}
.mdc-text-field--outlined .mdc-notched-outline--notched .mdc-notched-outline__notch {
  padding-top: 1px;
}
.mdc-text-field--focused.mdc-text-field--outlined .mdc-notched-outline--notched .mdc-notched-outline__notch {
  padding-top: 2px;
}
.mdc-notched-outline--notched .mdc-notched-outline__notch {
  padding-left: 0;
  padding-right: 8px;
  border-top: none;
}
[dir=rtl] .mdc-notched-outline--notched .mdc-notched-outline__notch {
  padding-left: 8px;
  padding-right: 0;
}
.mdc-notched-outline--no-label .mdc-notched-outline__notch {
  display: none;
}

.mdc-line-ripple::before, .mdc-line-ripple::after {
  position: absolute;
  bottom: 0;
  left: 0;
  width: 100%;
  border-bottom-style: solid;
  content: "";
}
.mdc-line-ripple::before {
  z-index: 1;
  border-bottom-width: var(--%NS%mat-form-field-filled-active-indicator-height, 1px);
}
.mdc-text-field--%NS%filled:not(.mdc-text-field--disabled) .mdc-line-ripple::before {
  border-bottom-color: var(--%NS%mat-form-field-filled-active-indicator-color, var(--%NS%mat-sys-on-surface-variant));
}
.mdc-text-field--%NS%filled:not(.mdc-text-field--disabled):not(.mdc-text-field--focused):hover .mdc-line-ripple::before {
  border-bottom-color: var(--%NS%mat-form-field-filled-hover-active-indicator-color, var(--%NS%mat-sys-on-surface));
}
.mdc-text-field--filled.mdc-text-field--disabled .mdc-line-ripple::before {
  border-bottom-color: var(--%NS%mat-form-field-filled-disabled-active-indicator-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 38%, transparent));
}
.mdc-text-field--%NS%filled:not(.mdc-text-field--disabled).mdc-text-field--invalid .mdc-line-ripple::before {
  border-bottom-color: var(--%NS%mat-form-field-filled-error-active-indicator-color, var(--%NS%mat-sys-error));
}
.mdc-text-field--%NS%filled:not(.mdc-text-field--disabled).mdc-text-field--%NS%invalid:not(.mdc-text-field--focused):hover .mdc-line-ripple::before {
  border-bottom-color: var(--%NS%mat-form-field-filled-error-hover-active-indicator-color, var(--%NS%mat-sys-on-error-container));
}
.mdc-line-ripple::after {
  transform: scaleX(0);
  opacity: 0;
  z-index: 2;
}
.mdc-text-field--filled .mdc-line-ripple::after {
  border-bottom-width: var(--%NS%mat-form-field-filled-focus-active-indicator-height, 2px);
}
.mdc-text-field--%NS%filled:not(.mdc-text-field--disabled) .mdc-line-ripple::after {
  border-bottom-color: var(--%NS%mat-form-field-filled-focus-active-indicator-color, var(--%NS%mat-sys-primary));
}
.mdc-text-field--filled.mdc-text-field--%NS%invalid:not(.mdc-text-field--disabled) .mdc-line-ripple::after {
  border-bottom-color: var(--%NS%mat-form-field-filled-error-focus-active-indicator-color, var(--%NS%mat-sys-error));
}

.mdc-line-ripple--%NS%active::after {
  transform: scaleX(1);
  opacity: 1;
}

.mdc-line-ripple--%NS%deactivating::after {
  opacity: 0;
}

.mdc-text-field--disabled {
  pointer-events: none;
}

.mat-mdc-form-field-textarea-control {
  vertical-align: middle;
  resize: vertical;
  box-sizing: border-box;
  height: auto;
  margin: 0;
  padding: 0;
  border: none;
  overflow: auto;
}

.mat-mdc-form-field-input-control.mat-mdc-form-field-input-control {
  -moz-osx-font-smoothing: grayscale;
  -webkit-font-smoothing: antialiased;
  font: inherit;
  letter-spacing: inherit;
  text-decoration: inherit;
  text-transform: inherit;
  border: none;
}

.mat-mdc-form-field .mat-mdc-floating-label.mdc-floating-label {
  -moz-osx-font-smoothing: grayscale;
  -webkit-font-smoothing: antialiased;
  line-height: normal;
  pointer-events: all;
  will-change: auto;
}

.mat-mdc-form-field:not(.mat-form-field-disabled) .mat-mdc-floating-label.mdc-floating-label {
  cursor: inherit;
}

.mdc-text-field--%NS%no-label:not(.mdc-text-field--textarea) .mat-mdc-form-field-input-control.mdc-text-field__input,
.mat-mdc-text-field-wrapper .mat-mdc-form-field-input-control {
  height: auto;
}

.mat-mdc-text-field-wrapper .mat-mdc-form-field-input-control.mdc-text-field__input[type=color] {
  height: 23px;
}

.mat-mdc-text-field-wrapper {
  height: auto;
  flex: auto;
  will-change: auto;
}

.mat-mdc-form-field-has-icon-prefix .mat-mdc-text-field-wrapper {
  padding-left: 0;
  --%NS%mat-mdc-form-field-label-offset-x: -16px;
}

.mat-mdc-form-field-has-icon-suffix .mat-mdc-text-field-wrapper {
  padding-right: 0;
}

[dir=rtl] .mat-mdc-text-field-wrapper {
  padding-left: 16px;
  padding-right: 16px;
}
[dir=rtl] .mat-mdc-form-field-has-icon-suffix .mat-mdc-text-field-wrapper {
  padding-left: 0;
}
[dir=rtl] .mat-mdc-form-field-has-icon-prefix .mat-mdc-text-field-wrapper {
  padding-right: 0;
}

.mat-form-field-disabled .mdc-text-field__input::placeholder {
  color: var(--%NS%mat-form-field-disabled-input-text-placeholder-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 38%, transparent));
}
.mat-form-field-disabled .mdc-text-field__input::-moz-placeholder {
  color: var(--%NS%mat-form-field-disabled-input-text-placeholder-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 38%, transparent));
}
.mat-form-field-disabled .mdc-text-field__input::-webkit-input-placeholder {
  color: var(--%NS%mat-form-field-disabled-input-text-placeholder-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 38%, transparent));
}
.mat-form-field-disabled .mdc-text-field__input:-ms-input-placeholder {
  color: var(--%NS%mat-form-field-disabled-input-text-placeholder-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 38%, transparent));
}

.mat-mdc-form-field-label-always-float .mdc-text-field__input::placeholder {
  transition-delay: 40ms;
  transition-duration: 110ms;
  opacity: 1;
}

.mat-mdc-text-field-wrapper .mat-mdc-form-field-infix .mat-mdc-floating-label {
  left: auto;
  right: auto;
}

.mat-mdc-text-field-wrapper.mdc-text-field--outlined .mdc-text-field__input {
  display: inline-block;
}

.mat-mdc-form-field .mat-mdc-text-field-wrapper.mdc-text-field .mdc-notched-outline__notch {
  padding-top: 0;
}

.mat-mdc-form-field.mat-mdc-form-field.mat-mdc-form-field.mat-mdc-form-field.mat-mdc-form-field.mat-mdc-form-field .mdc-notched-outline__notch {
  border-left: 1px solid transparent;
}

[dir=rtl] .mat-mdc-form-field.mat-mdc-form-field.mat-mdc-form-field.mat-mdc-form-field.mat-mdc-form-field.mat-mdc-form-field .mdc-notched-outline__notch {
  border-left: none;
  border-right: 1px solid transparent;
}

.mat-mdc-form-field-infix {
  min-height: var(--%NS%mat-form-field-container-height, 56px);
  padding-top: var(--%NS%mat-form-field-filled-with-label-container-padding-top, 24px);
  padding-bottom: var(--%NS%mat-form-field-filled-with-label-container-padding-bottom, 8px);
}
.mdc-text-field--outlined .mat-mdc-form-field-infix, .mdc-text-field--no-label .mat-mdc-form-field-infix {
  padding-top: var(--%NS%mat-form-field-container-vertical-padding, 16px);
  padding-bottom: var(--%NS%mat-form-field-container-vertical-padding, 16px);
}

.mat-mdc-text-field-wrapper .mat-mdc-form-field-flex .mat-mdc-floating-label {
  top: calc(var(--%NS%mat-form-field-container-height, 56px) / 2);
}

.mdc-text-field--filled .mat-mdc-floating-label {
  display: var(--%NS%mat-form-field-filled-label-display, block);
}

.mat-mdc-text-field-wrapper.mdc-text-field--outlined .mdc-notched-outline--upgraded .mdc-floating-label--float-above {
  --%NS%mat-mdc-form-field-label-transform: translateY(calc(calc(6.75px + var(--%NS%mat-form-field-container-height, 56px) / 2) * -1))
    scale(var(--%NS%mat-mdc-form-field-floating-label-scale, 0.75));
  transform: var(--%NS%mat-mdc-form-field-label-transform);
}

@keyframes _mat-form-field-subscript-animation {
  from {
    opacity: 0;
    transform: translateY(-5px);
  }
  to {
    opacity: 1;
    transform: translateY(0);
  }
}
.mat-mdc-form-field-subscript-wrapper {
  box-sizing: border-box;
  width: 100%;
  position: relative;
}

.mat-mdc-form-field-hint-wrapper,
.mat-mdc-form-field-error-wrapper {
  position: absolute;
  top: 0;
  left: 0;
  right: 0;
  padding: 0 16px;
  opacity: 1;
  transform: translateY(0);
  animation: _mat-form-field-subscript-animation 0ms cubic-bezier(0.55, 0, 0.55, 0.2);
}

.mat-mdc-form-field-subscript-dynamic-size .mat-mdc-form-field-hint-wrapper,
.mat-mdc-form-field-subscript-dynamic-size .mat-mdc-form-field-error-wrapper {
  position: static;
}

.mat-mdc-form-field-bottom-align::before {
  content: "";
  display: inline-block;
  height: 16px;
}

.mat-mdc-form-field-bottom-align.mat-mdc-form-field-subscript-dynamic-size::before {
  content: unset;
}

.mat-mdc-form-field-hint-end {
  order: 1;
}

.mat-mdc-form-field-hint-wrapper {
  display: flex;
}

.mat-mdc-form-field-hint-spacer {
  flex: 1 0 1em;
}

.mat-mdc-form-field-error {
  display: block;
  color: var(--%NS%mat-form-field-error-text-color, var(--%NS%mat-sys-error));
}

.mat-mdc-form-field-subscript-wrapper,
.mat-mdc-form-field-bottom-align::before {
  -moz-osx-font-smoothing: grayscale;
  -webkit-font-smoothing: antialiased;
  font-family: var(--%NS%mat-form-field-subscript-text-font, var(--%NS%mat-sys-body-small-font));
  line-height: var(--%NS%mat-form-field-subscript-text-line-height, var(--%NS%mat-sys-body-small-line-height));
  font-size: var(--%NS%mat-form-field-subscript-text-size, var(--%NS%mat-sys-body-small-size));
  letter-spacing: var(--%NS%mat-form-field-subscript-text-tracking, var(--%NS%mat-sys-body-small-tracking));
  font-weight: var(--%NS%mat-form-field-subscript-text-weight, var(--%NS%mat-sys-body-small-weight));
}

.mat-mdc-form-field-focus-overlay {
  top: 0;
  left: 0;
  right: 0;
  bottom: 0;
  position: absolute;
  opacity: 0;
  pointer-events: none;
  background-color: var(--%NS%mat-form-field-state-layer-color, var(--%NS%mat-sys-on-surface));
}
.mat-mdc-text-field-wrapper:hover .mat-mdc-form-field-focus-overlay {
  opacity: var(--%NS%mat-form-field-hover-state-layer-opacity, var(--%NS%mat-sys-hover-state-layer-opacity));
}
.mat-mdc-form-field.mat-focused .mat-mdc-form-field-focus-overlay {
  opacity: var(--%NS%mat-form-field-focus-state-layer-opacity, 0);
}

select.mat-mdc-form-field-input-control {
  -moz-appearance: none;
  -webkit-appearance: none;
  background-color: transparent;
  display: inline-flex;
  box-sizing: border-box;
}
select.mat-mdc-form-field-input-control:not(:disabled) {
  cursor: pointer;
}
select.mat-mdc-form-field-input-control:not(.mat-mdc-native-select-inline) option {
  color: var(--%NS%mat-form-field-select-option-text-color, var(--%NS%mat-sys-neutral10));
}
select.mat-mdc-form-field-input-control:not(.mat-mdc-native-select-inline) option:disabled {
  color: var(--%NS%mat-form-field-select-disabled-option-text-color, color-mix(in srgb, var(--%NS%mat-sys-neutral10) 38%, transparent));
}

.mat-mdc-form-field-type-mat-native-select .mat-mdc-form-field-infix::after {
  content: "";
  width: 0;
  height: 0;
  border-left: 5px solid transparent;
  border-right: 5px solid transparent;
  border-top: 5px solid;
  position: absolute;
  right: 0;
  top: 50%;
  margin-top: -2.5px;
  pointer-events: none;
  color: var(--%NS%mat-form-field-enabled-select-arrow-color, var(--%NS%mat-sys-on-surface-variant));
}
[dir=rtl] .mat-mdc-form-field-type-mat-native-select .mat-mdc-form-field-infix::after {
  right: auto;
  left: 0;
}
.mat-mdc-form-field-type-mat-native-select.mat-focused .mat-mdc-form-field-infix::after {
  color: var(--%NS%mat-form-field-focus-select-arrow-color, var(--%NS%mat-sys-primary));
}
.mat-mdc-form-field-type-mat-native-select.mat-form-field-disabled .mat-mdc-form-field-infix::after {
  color: var(--%NS%mat-form-field-disabled-select-arrow-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 38%, transparent));
}
.mat-mdc-form-field-type-mat-native-select .mat-mdc-form-field-input-control {
  padding-right: 15px;
}
[dir=rtl] .mat-mdc-form-field-type-mat-native-select .mat-mdc-form-field-input-control {
  padding-right: 0;
  padding-left: 15px;
}

@media (forced-colors: active) {
  .mat-form-field-appearance-fill .mat-mdc-text-field-wrapper {
    outline: solid 1px;
  }
}
@media (forced-colors: active) {
  .mat-form-field-appearance-fill.mat-form-field-disabled .mat-mdc-text-field-wrapper {
    outline-color: GrayText;
  }
}

@media (forced-colors: active) {
  .mat-form-field-appearance-fill.mat-focused .mat-mdc-text-field-wrapper {
    outline: dashed 3px;
  }
}

@media (forced-colors: active) {
  .mat-mdc-form-field.mat-focused .mdc-notched-outline {
    border: dashed 3px;
  }
}

.mat-mdc-form-field-input-control[type=date], .mat-mdc-form-field-input-control[type=datetime], .mat-mdc-form-field-input-control[type=datetime-local], .mat-mdc-form-field-input-control[type=month], .mat-mdc-form-field-input-control[type=week], .mat-mdc-form-field-input-control[type=time] {
  line-height: 1;
}
.mat-mdc-form-field-input-control::-webkit-datetime-edit {
  line-height: 1;
  padding: 0;
  margin-bottom: -2px;
}

.mat-mdc-form-field {
  --%NS%mat-mdc-form-field-floating-label-scale: 0.75;
  display: inline-flex;
  flex-direction: column;
  min-width: 0;
  text-align: left;
  -moz-osx-font-smoothing: grayscale;
  -webkit-font-smoothing: antialiased;
  font-family: var(--%NS%mat-form-field-container-text-font, var(--%NS%mat-sys-body-large-font));
  line-height: var(--%NS%mat-form-field-container-text-line-height, var(--%NS%mat-sys-body-large-line-height));
  font-size: var(--%NS%mat-form-field-container-text-size, var(--%NS%mat-sys-body-large-size));
  letter-spacing: var(--%NS%mat-form-field-container-text-tracking, var(--%NS%mat-sys-body-large-tracking));
  font-weight: var(--%NS%mat-form-field-container-text-weight, var(--%NS%mat-sys-body-large-weight));
}
.mat-mdc-form-field .mdc-text-field--outlined .mdc-floating-label--float-above {
  font-size: calc(var(--%NS%mat-form-field-outlined-label-text-populated-size) * var(--%NS%mat-mdc-form-field-floating-label-scale));
}
.mat-mdc-form-field .mdc-text-field--outlined .mdc-notched-outline--upgraded .mdc-floating-label--float-above {
  font-size: var(--%NS%mat-form-field-outlined-label-text-populated-size);
}
[dir=rtl] .mat-mdc-form-field {
  text-align: right;
}

.mat-mdc-form-field-flex {
  display: inline-flex;
  align-items: baseline;
  box-sizing: border-box;
  width: 100%;
}

.mat-mdc-text-field-wrapper {
  width: 100%;
  z-index: 0;
}

.mat-mdc-form-field-icon-prefix,
.mat-mdc-form-field-icon-suffix {
  align-self: center;
  line-height: 0;
  pointer-events: auto;
  position: relative;
  z-index: 1;
}
.mat-mdc-form-field-icon-prefix > .mat-icon,
.mat-mdc-form-field-icon-suffix > .mat-icon {
  padding: 0 12px;
  box-sizing: content-box;
}

.mat-mdc-form-field-icon-prefix {
  color: var(--%NS%mat-form-field-leading-icon-color, var(--%NS%mat-sys-on-surface-variant));
}
.mat-form-field-disabled .mat-mdc-form-field-icon-prefix {
  color: var(--%NS%mat-form-field-disabled-leading-icon-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 38%, transparent));
}

.mat-mdc-form-field-icon-suffix {
  color: var(--%NS%mat-form-field-trailing-icon-color, var(--%NS%mat-sys-on-surface-variant));
}
.mat-form-field-disabled .mat-mdc-form-field-icon-suffix {
  color: var(--%NS%mat-form-field-disabled-trailing-icon-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 38%, transparent));
}
.mat-form-field-invalid .mat-mdc-form-field-icon-suffix {
  color: var(--%NS%mat-form-field-error-trailing-icon-color, var(--%NS%mat-sys-error));
}
.mat-form-field-invalid:not(.mat-focused):not(.mat-form-field-disabled) .mat-mdc-text-field-wrapper:hover .mat-mdc-form-field-icon-suffix {
  color: var(--%NS%mat-form-field-error-hover-trailing-icon-color, var(--%NS%mat-sys-on-error-container));
}
.mat-form-field-invalid.mat-focused .mat-mdc-text-field-wrapper .mat-mdc-form-field-icon-suffix {
  color: var(--%NS%mat-form-field-error-focus-trailing-icon-color, var(--%NS%mat-sys-error));
}

.mat-mdc-form-field-icon-prefix,
[dir=rtl] .mat-mdc-form-field-icon-suffix {
  padding: 0 4px 0 0;
}

.mat-mdc-form-field-icon-suffix,
[dir=rtl] .mat-mdc-form-field-icon-prefix {
  padding: 0 0 0 4px;
}

.mat-mdc-form-field-subscript-wrapper .mat-icon,
.mat-mdc-form-field label .mat-icon {
  width: 1em;
  height: 1em;
  font-size: inherit;
}

.mat-mdc-form-field-infix {
  flex: auto;
  min-width: 0;
  width: 180px;
  position: relative;
  box-sizing: border-box;
}
.mat-mdc-form-field-infix:has(textarea[cols]) {
  width: auto;
}

.mat-mdc-form-field .mdc-notched-outline__notch {
  margin-left: -1px;
  -webkit-clip-path: inset(-9em -999em -9em 1px);
  clip-path: inset(-9em -999em -9em 1px);
}
[dir=rtl] .mat-mdc-form-field .mdc-notched-outline__notch {
  margin-left: 0;
  margin-right: -1px;
  -webkit-clip-path: inset(-9em 1px -9em -999em);
  clip-path: inset(-9em 1px -9em -999em);
}

.mat-mdc-form-field.mat-form-field-animations-enabled .mdc-floating-label {
  transition: transform 150ms cubic-bezier(0.4, 0, 0.2, 1), color 150ms cubic-bezier(0.4, 0, 0.2, 1);
}
.mat-mdc-form-field.mat-form-field-animations-enabled .mdc-text-field__input {
  transition: opacity 150ms cubic-bezier(0.4, 0, 0.2, 1);
}
.mat-mdc-form-field.mat-form-field-animations-enabled .mdc-text-field__input::placeholder {
  transition: opacity 67ms cubic-bezier(0.4, 0, 0.2, 1);
}
.mat-mdc-form-field.mat-form-field-animations-enabled .mdc-text-field__input::-moz-placeholder {
  transition: opacity 67ms cubic-bezier(0.4, 0, 0.2, 1);
}
.mat-mdc-form-field.mat-form-field-animations-enabled .mdc-text-field__input::-webkit-input-placeholder {
  transition: opacity 67ms cubic-bezier(0.4, 0, 0.2, 1);
}
.mat-mdc-form-field.mat-form-field-animations-enabled .mdc-text-field__input:-ms-input-placeholder {
  transition: opacity 67ms cubic-bezier(0.4, 0, 0.2, 1);
}
.mat-mdc-form-field.mat-form-field-animations-enabled.mdc-text-field--no-label .mdc-text-field__input::placeholder, .mat-mdc-form-field.mat-form-field-animations-enabled.mdc-text-field--focused .mdc-text-field__input::placeholder {
  transition-delay: 40ms;
  transition-duration: 110ms;
}
.mat-mdc-form-field.mat-form-field-animations-enabled.mdc-text-field--no-label .mdc-text-field__input::-moz-placeholder, .mat-mdc-form-field.mat-form-field-animations-enabled.mdc-text-field--focused .mdc-text-field__input::-moz-placeholder {
  transition-delay: 40ms;
  transition-duration: 110ms;
}
.mat-mdc-form-field.mat-form-field-animations-enabled.mdc-text-field--no-label .mdc-text-field__input::-webkit-input-placeholder, .mat-mdc-form-field.mat-form-field-animations-enabled.mdc-text-field--focused .mdc-text-field__input::-webkit-input-placeholder {
  transition-delay: 40ms;
  transition-duration: 110ms;
}
.mat-mdc-form-field.mat-form-field-animations-enabled.mdc-text-field--no-label .mdc-text-field__input:-ms-input-placeholder, .mat-mdc-form-field.mat-form-field-animations-enabled.mdc-text-field--focused .mdc-text-field__input:-ms-input-placeholder {
  transition-delay: 40ms;
  transition-duration: 110ms;
}
.mat-mdc-form-field.mat-form-field-animations-enabled .mdc-text-field--%NS%filled:not(.mdc-ripple-upgraded):focus .mdc-text-field__ripple::before {
  transition-duration: 75ms;
}
.mat-mdc-form-field.mat-form-field-animations-enabled .mdc-line-ripple::after {
  transition: transform 180ms cubic-bezier(0.4, 0, 0.2, 1), opacity 180ms cubic-bezier(0.4, 0, 0.2, 1);
}
.mat-mdc-form-field.mat-form-field-animations-enabled .mat-mdc-form-field-hint-wrapper,
.mat-mdc-form-field.mat-form-field-animations-enabled .mat-mdc-form-field-error-wrapper {
  animation-duration: 300ms;
}

.mdc-notched-outline .mdc-floating-label {
  max-width: calc(100% + 1px);
}

.mdc-notched-outline--upgraded .mdc-floating-label--float-above {
  max-width: calc(133.3333333333% + 1px);
}
`],encapsulation:2})})()}return t})();var Un=(()=>{class t{static \u0275fac=function(r){return new(r||t)};static \u0275mod=j({type:t});static \u0275inj=L({imports:[_S,vi,xe]})}return t})();var pP=(()=>{class t{static \u0275fac=function(r){return new(r||t)};static \u0275cmp=k({type:t,selectors:[["ng-component"]],hostAttrs:["cdk-text-field-style-loader",""],decls:0,vars:0,template:function(r,i){},styles:[`textarea.cdk-textarea-autosize {
  resize: none;
}

textarea.cdk-textarea-autosize-measuring {
  padding: 2px 0 !important;
  box-sizing: content-box !important;
  height: auto !important;
  overflow: hidden !important;
}

textarea.cdk-textarea-autosize-measuring-firefox {
  padding: 2px 0 !important;
  box-sizing: content-box !important;
  height: 0 !important;
}

@keyframes cdk-text-field-autofill-start { /*!*/ }
@keyframes cdk-text-field-autofill-end { /*!*/ }
.cdk-text-field-autofill-monitored:-webkit-autofill {
  animation: cdk-text-field-autofill-start 0s 1ms;
}

.cdk-text-field-autofill-monitored:not(:-webkit-autofill) {
  animation: cdk-text-field-autofill-end 0s 1ms;
}
`],encapsulation:2})}return t})(),hP={passive:!0},UE=(()=>{class t{_platform=f(Ae);_ngZone=f(A);_renderer=f(st).createRenderer(null,null);_styleLoader=f(yt);_monitoredElements=new Map;monitor(e){if(!this._platform.isBrowser)return Ge;this._styleLoader.load(pP);let r=pn(e),i=this._monitoredElements.get(r);if(i)return i.subject;let o=new D,a="cdk-text-field-autofilled",s=c=>{c.animationName==="cdk-text-field-autofill-start"&&!r.classList.contains(a)?(r.classList.add(a),this._ngZone.run(()=>o.next({target:c.target,isAutofilled:!0}))):c.animationName==="cdk-text-field-autofill-end"&&r.classList.contains(a)&&(r.classList.remove(a),this._ngZone.run(()=>o.next({target:c.target,isAutofilled:!1})))},l=this._ngZone.runOutsideAngular(()=>(r.classList.add("cdk-text-field-autofill-monitored"),this._renderer.listen(r,"animationstart",s,hP)));return this._monitoredElements.set(r,{subject:o,unlisten:l}),o}stopMonitoring(e){let r=pn(e),i=this._monitoredElements.get(r);i&&(i.unlisten(),i.subject.complete(),r.classList.remove("cdk-text-field-autofill-monitored"),r.classList.remove("cdk-text-field-autofilled"),this._monitoredElements.delete(r))}ngOnDestroy(){this._monitoredElements.forEach((e,r)=>this.stopMonitoring(r))}static \u0275fac=function(r){return new(r||t)};static \u0275prov=M({token:t,factory:t.\u0275fac})}return t})();var HE=(()=>{class t{static \u0275fac=function(r){return new(r||t)};static \u0275mod=j({type:t});static \u0275inj=L({})}return t})();var zE=new v("MAT_INPUT_VALUE_ACCESSOR");var Pf=(()=>{class t{isErrorState(e,r){return!!(e&&e.invalid&&(e.touched||r&&r.submitted))}isSignalErrorState(e){if(!e)return!1;let r=e().invalid(),i=e().touched();return r&&i}static \u0275fac=function(r){return new(r||t)};static \u0275prov=M({token:t,factory:t.\u0275fac})}return t})();var La=class{_defaultMatcher;_parentFormGroup;_parentForm;_stateChanges;errorState=!1;matcher;ngControl;formField;constructor(n,e,r,i,o){this._defaultMatcher=n,this._parentFormGroup=r,this._parentForm=i,this._stateChanges=o,e?At(e.field)&&!e.updateValueAndValidity?(this.formField=e,this.ngControl=null):(this.formField=null,this.ngControl=e):this.ngControl=this.formField=null}updateErrorState(){let n=this.errorState,e=this._getCurrentErrorState(this.matcher||this._defaultMatcher);e!==n&&(this.errorState=e,this._stateChanges.next())}_getCurrentErrorState(n){if(this.formField&&n?.isSignalErrorState)return n.isSignalErrorState(this.formField.field())??!1;let e=this._parentFormGroup||this._parentForm,r=this.ngControl?this.ngControl.control:null;return n?.isErrorState(r,e)??!1}};var gP=["button","checkbox","file","hidden","image","radio","range","reset","submit"],bP=new v("MAT_INPUT_CONFIG"),Va=(()=>{class t{_elementRef=f(V);_platform=f(Ae);ngControl=f(Nn,{optional:!0,self:!0});_autofillMonitor=f(UE);_ngZone=f(A);_formField=f(Xl,{optional:!0});_renderer=f(Te);_uid=f(tt).getId("mat-input-");_previousNativeValue;_inputValueAccessor;_signalBasedValueAccessor;_previousPlaceholder=null;_errorStateTracker;_config=f(bP,{optional:!0});_cleanupIosKeyup;_cleanupWebkitWheel;_isServer=!1;_isNativeSelect=!1;_isTextarea=!1;_isInFormField=!1;focused=!1;stateChanges=new D;controlType="mat-input";autofilled=!1;get disabled(){return this._disabled}set disabled(e){this._disabled=Ia(e),this.focused&&(this.focused=!1,this.stateChanges.next())}_disabled=!1;get id(){return this._id}set id(e){this._id=e||this._uid}_id;placeholder;name;get required(){return this._required??this.ngControl?.control?.hasValidator($e.required)??!1}set required(e){this._required=Ia(e)}_required;get type(){return this._type}set type(e){this._type=e||"text",this._validateType(),!this._isTextarea&&Ab().has(this._type)&&(this._elementRef.nativeElement.type=this._type)}_type="text";get errorStateMatcher(){return this._errorStateTracker.matcher}set errorStateMatcher(e){this._errorStateTracker.matcher=e}userAriaDescribedBy;get value(){return this._signalBasedValueAccessor?this._signalBasedValueAccessor.value():this._inputValueAccessor.value}set value(e){e!==this.value&&(this._signalBasedValueAccessor?this._signalBasedValueAccessor.value.set(e):this._inputValueAccessor.value=e,this.stateChanges.next())}get readonly(){return this._readonly}set readonly(e){this._readonly=Ia(e)}_readonly=!1;disabledInteractive;get errorState(){return this._errorStateTracker.errorState}set errorState(e){this._errorStateTracker.errorState=e}_neverEmptyInputTypes=["date","datetime","datetime-local","month","time","week"].filter(e=>Ab().has(e));constructor(){let e=f(_o,{optional:!0}),r=f(xo,{optional:!0}),i=f(Pf),o=f(zE,{optional:!0,self:!0}),a=f(Pa,{optional:!0,self:!0}),s=this._elementRef.nativeElement,l=s.nodeName.toLowerCase();o?At(o.value)?this._signalBasedValueAccessor=o:this._inputValueAccessor=o:this._inputValueAccessor=s,this._previousNativeValue=this.value,this.id=this.id,this._platform.IOS&&this._ngZone.runOutsideAngular(()=>{this._cleanupIosKeyup=this._renderer.listen(s,"keyup",this._iOSKeyupListener)}),this._errorStateTracker=new La(i,a||this.ngControl,r,e,this.stateChanges),this._isServer=!this._platform.isBrowser,this._isNativeSelect=l==="select",this._isTextarea=l==="textarea",this._isInFormField=!!this._formField,this.disabledInteractive=this._config?.disabledInteractive||!1,this._isNativeSelect&&(this.controlType=s.multiple?"mat-native-select-multiple":"mat-native-select"),this._signalBasedValueAccessor&&on(()=>{this._signalBasedValueAccessor.value(),this.stateChanges.next()})}ngAfterViewInit(){this._platform.isBrowser&&this._autofillMonitor.monitor(this._elementRef.nativeElement).subscribe(e=>{this.autofilled=e.isAutofilled,this.stateChanges.next()})}ngOnChanges(){this.stateChanges.next()}ngOnDestroy(){this.stateChanges.complete(),this._platform.isBrowser&&this._autofillMonitor.stopMonitoring(this._elementRef.nativeElement),this._cleanupIosKeyup?.(),this._cleanupWebkitWheel?.()}ngDoCheck(){this.ngControl&&(this.updateErrorState(),this.ngControl.disabled!==null&&this.ngControl.disabled!==this.disabled&&(this.disabled=this.ngControl.disabled,this.stateChanges.next())),this._dirtyCheckNativeValue(),this._dirtyCheckPlaceholder()}focus(e){this._elementRef.nativeElement.focus(e)}updateErrorState(){this._errorStateTracker.updateErrorState()}_focusChanged(e){if(e!==this.focused){if(!this._isNativeSelect&&e&&this.disabled&&this.disabledInteractive){let r=this._elementRef.nativeElement;r.type==="number"?(r.type="text",r.setSelectionRange(0,0),r.type="number"):r.setSelectionRange(0,0)}this.focused=e,this.stateChanges.next()}}_onInput(){}_dirtyCheckNativeValue(){let e=this._elementRef.nativeElement.value;this._previousNativeValue!==e&&(this._previousNativeValue=e,this.stateChanges.next())}_dirtyCheckPlaceholder(){let e=this._getPlaceholder();if(e!==this._previousPlaceholder){let r=this._elementRef.nativeElement;this._previousPlaceholder=e,e?r.setAttribute("placeholder",e):r.removeAttribute("placeholder")}}_getPlaceholder(){return this.placeholder||null}_validateType(){gP.indexOf(this._type)>-1}_isNeverEmpty(){return this._neverEmptyInputTypes.indexOf(this._type)>-1}_isBadInput(){let e=this._elementRef.nativeElement.validity;return e&&e.badInput}get empty(){return!this._isNeverEmpty()&&!this._elementRef.nativeElement.value&&!this._isBadInput()&&!this.autofilled}get shouldLabelFloat(){if(this._isNativeSelect){let e=this._elementRef.nativeElement,r=e.options[0];return this.focused||e.multiple||!this.empty||!!(e.selectedIndex>-1&&r&&r.label)}else return this.focused&&!this.disabled||!this.empty}get describedByIds(){return this._elementRef.nativeElement.getAttribute("aria-describedby")?.split(" ")||[]}setDescribedByIds(e){let r=this._elementRef.nativeElement;e.length?r.setAttribute("aria-describedby",e.join(" ")):r.removeAttribute("aria-describedby")}onContainerClick(){this.focused||this.focus()}_isInlineSelect(){let e=this._elementRef.nativeElement;return this._isNativeSelect&&(e.multiple||e.size>1)}_iOSKeyupListener=e=>{let r=e.target;!r.value&&r.selectionStart===0&&r.selectionEnd===0&&(r.setSelectionRange(1,1),r.setSelectionRange(0,0))};_getReadonlyAttribute(){return this._isNativeSelect?null:this.readonly||this.disabled&&this.disabledInteractive?"true":null}static \u0275fac=function(r){return new(r||t)};static \u0275dir=I({type:t,selectors:[["input","matInput",""],["textarea","matInput",""],["select","matNativeControl",""],["input","matNativeControl",""],["textarea","matNativeControl",""]],hostAttrs:[1,"mat-mdc-input-element"],hostVars:21,hostBindings:function(r,i){r&1&&ge("focus",function(){return i._focusChanged(!0)})("blur",function(){return i._focusChanged(!1)})("input",function(){return i._onInput()}),r&2&&(Vn("id",i.id)("disabled",i.disabled&&!i.disabledInteractive)("required",i.required),ve("name",i.name||null)("readonly",i._getReadonlyAttribute())("aria-disabled",i.disabled&&i.disabledInteractive?"true":null)("aria-invalid",i.empty&&i.required?null:i.errorState)("aria-required",i.required)("id",i.id),ie("mat-input-server",i._isServer)("mat-mdc-form-field-textarea-control",i._isInFormField&&i._isTextarea)("mat-mdc-form-field-input-control",i._isInFormField)("mat-mdc-input-disabled-interactive",i.disabledInteractive)("mdc-text-field__input",i._isInFormField)("mat-mdc-native-select-inline",i._isInlineSelect()))},inputs:{disabled:"disabled",id:"id",placeholder:"placeholder",name:"name",required:"required",type:"type",errorStateMatcher:"errorStateMatcher",userAriaDescribedBy:[0,"aria-describedby","userAriaDescribedBy"],value:"value",readonly:"readonly",disabledInteractive:[2,"disabledInteractive","disabledInteractive",T]},exportAs:["matInput"],features:[_e([{provide:Zl,useExisting:t}]),Le]})}return t})(),ja=(()=>{class t{static \u0275fac=function(r){return new(r||t)};static \u0275mod=j({type:t});static \u0275inj=L({imports:[Un,Un,HE,xe]})}return t})();var $E=(()=>{class t{labelPosition="after";static \u0275fac=function(r){return new(r||t)};static \u0275cmp=(function(){return k({type:t,selectors:[["","mat-internal-form-field",""]],hostAttrs:[1,"mdc-form-field","mat-internal-form-field"],hostVars:2,hostBindings:function(i,o){i&2&&ie("mdc-form-field--align-end",o.labelPosition==="before")},inputs:{labelPosition:"labelPosition"},ngContentSelectors:["*"],decls:1,vars:0,template:function(i,o){i&1&&(De(),q(0))},styles:[`.mat-internal-form-field {
  -moz-osx-font-smoothing: grayscale;
  -webkit-font-smoothing: antialiased;
  display: inline-flex;
  align-items: center;
  vertical-align: middle;
}
.mat-internal-form-field > label, .mat-internal-form-field > .mat-internal-form-field-label {
  margin-left: 0;
  margin-right: auto;
  padding-left: 4px;
  padding-right: 0;
  order: 0;
}
[dir=rtl] .mat-internal-form-field > label, [dir=rtl] .mat-internal-form-field > .mat-internal-form-field-label {
  margin-left: auto;
  margin-right: 0;
  padding-left: 0;
  padding-right: 4px;
}

.mdc-form-field--align-end > label, .mdc-form-field--align-end > .mat-internal-form-field-label {
  margin-left: auto;
  margin-right: 0;
  padding-left: 0;
  padding-right: 4px;
  order: -1;
}
[dir=rtl] .mdc-form-field--align-end .mdc-form-field--align-end label, [dir=rtl] .mdc-form-field--align-end .mdc-form-field--align-end .mat-internal-form-field-label {
  margin-left: 0;
  margin-right: auto;
  padding-left: 4px;
  padding-right: 0;
}
`],encapsulation:2})})()}return t})();var fv={color:"accent",clickAction:"check-indeterminate",disabledInteractive:!1},vP=new v("mat-checkbox-default-options",{providedIn:"root",factory:()=>fv}),Pt=(function(t){return t[t.Init=0]="Init",t[t.Checked=1]="Checked",t[t.Unchecked=2]="Unchecked",t[t.Indeterminate=3]="Indeterminate",t})(Pt||{}),mv=class{source;checked},Ql=(()=>{class t{_elementRef=f(V);_changeDetectorRef=f(Ve);_ngZone=f(A);_animationsDisabled=_t();_options=f(vP,{optional:!0});_injector=f(pe);_signalFormField=null;focus(){this._inputElement.nativeElement.focus()}_createChangeEvent(e){let r=new mv;return r.source=this,r.checked=e,r}_getAnimationTargetElement(){return this._inputElement?.nativeElement}_animationClasses={uncheckedToChecked:"mdc-checkbox--anim-unchecked-checked",uncheckedToIndeterminate:"mdc-checkbox--anim-unchecked-indeterminate",checkedToUnchecked:"mdc-checkbox--anim-checked-unchecked",checkedToIndeterminate:"mdc-checkbox--anim-checked-indeterminate",indeterminateToChecked:"mdc-checkbox--anim-indeterminate-checked",indeterminateToUnchecked:"mdc-checkbox--anim-indeterminate-unchecked"};ariaLabel="";ariaLabelledby=null;ariaDescribedby;ariaExpanded;ariaControls;ariaOwns;_uniqueId;id;get inputId(){return`${this.id||this._uniqueId}-input`}required=!1;labelPosition="after";name=null;change=new F;indeterminateChange=new F;value;disableRipple=!1;_inputElement;tabIndex;color;disabledInteractive;_onTouched=()=>{};_currentAnimationClass="";_currentCheckState=Pt.Init;_controlValueAccessorChangeFn=()=>{};_validatorChangeFn=()=>{};constructor(){f(yt).load(or);let e=f(new Sn("tabindex"),{optional:!0});this._options=this._options||fv,this.color=this._options.color||fv.color,this.tabIndex=e==null?0:parseInt(e)||0,this.id=this._uniqueId=f(tt).getId("mat-mdc-checkbox-"),this.disabledInteractive=this._options?.disabledInteractive??!1}ngOnChanges(e){e.required&&this._validatorChangeFn()}ngOnInit(){this._signalFormField=this._injector.get(Pa,void 0,{optional:!0,self:!0})}ngAfterViewInit(){this._syncIndeterminate(this.indeterminate)}get checked(){return this._checked}set checked(e){e!=this.checked&&(this._checked=e,this._changeDetectorRef.markForCheck())}_checked=!1;get disabled(){return this._disabled}set disabled(e){e!==this.disabled&&(this._disabled=e,this._changeDetectorRef.markForCheck())}_disabled=!1;get indeterminate(){return this._indeterminate()}set indeterminate(e){let r=e!=this._indeterminate();this._indeterminate.set(e),r&&(e?this._transitionCheckState(Pt.Indeterminate):this._transitionCheckState(this.checked?Pt.Checked:Pt.Unchecked),this.indeterminateChange.emit(e)),this._syncIndeterminate(e)}_indeterminate=Z(!1);_isRippleDisabled(){return this.disableRipple||this.disabled}_onLabelTextChange(){this._changeDetectorRef.detectChanges()}writeValue(e){this.checked=!!e}registerOnChange(e){this._controlValueAccessorChangeFn=e}registerOnTouched(e){this._onTouched=e}setDisabledState(e){this.disabled=e}validate(e){return this.required&&e.value!==!0&&!this._signalFormField?{required:!0}:null}registerOnValidatorChange(e){this._validatorChangeFn=e}_transitionCheckState(e){let r=this._currentCheckState,i=this._getAnimationTargetElement();if(!(r===e||!i)&&(this._currentAnimationClass&&i.classList.remove(this._currentAnimationClass),this._currentAnimationClass=this._getAnimationClassForCheckStateTransition(r,e),this._currentCheckState=e,this._currentAnimationClass.length>0)){i.classList.add(this._currentAnimationClass);let o=this._currentAnimationClass;this._ngZone.runOutsideAngular(()=>{setTimeout(()=>{i.classList.remove(o)},1e3)})}}_emitChangeEvent(){this._controlValueAccessorChangeFn(this.checked),this.change.emit(this._createChangeEvent(this.checked)),this._inputElement&&(this._inputElement.nativeElement.checked=this.checked)}toggle(){this.checked=!this.checked,this._controlValueAccessorChangeFn(this.checked)}_handleInputClick(){let e=this._options?.clickAction;!this.disabled&&e!=="noop"?(this.indeterminate&&e!=="check"&&Promise.resolve().then(()=>{this._indeterminate.set(!1),this.indeterminateChange.emit(!1)}),this._checked=!this._checked,this._transitionCheckState(this._checked?Pt.Checked:Pt.Unchecked),this._emitChangeEvent()):(this.disabled&&this.disabledInteractive||!this.disabled&&e==="noop")&&(this._inputElement.nativeElement.checked=this.checked,this._inputElement.nativeElement.indeterminate=this.indeterminate)}_onInteractionEvent(e){e.stopPropagation()}_onBlur(){Promise.resolve().then(()=>{this._onTouched(),this._changeDetectorRef.markForCheck()})}_getAnimationClassForCheckStateTransition(e,r){if(this._animationsDisabled)return"";switch(e){case Pt.Init:if(r===Pt.Checked)return this._animationClasses.uncheckedToChecked;if(r==Pt.Indeterminate)return this._checked?this._animationClasses.checkedToIndeterminate:this._animationClasses.uncheckedToIndeterminate;break;case Pt.Unchecked:return r===Pt.Checked?this._animationClasses.uncheckedToChecked:this._animationClasses.uncheckedToIndeterminate;case Pt.Checked:return r===Pt.Unchecked?this._animationClasses.checkedToUnchecked:this._animationClasses.checkedToIndeterminate;case Pt.Indeterminate:return r===Pt.Checked?this._animationClasses.indeterminateToChecked:this._animationClasses.indeterminateToUnchecked}return""}_syncIndeterminate(e){let r=this._inputElement;r&&(r.nativeElement.indeterminate=e)}_onInputClick(){this._handleInputClick()}_preventBubblingFromLabel(e){e.target&&this._inputElement&&e.target!==this._inputElement.nativeElement&&e.stopPropagation()}static \u0275fac=function(r){return new(r||t)};static \u0275cmp=(function(){let e=["input"],r=["*"];return k({type:t,selectors:[["mat-checkbox"]],viewQuery:function(o,a){if(o&1&&Dt(e,5),o&2){let s;J(s=ee())&&(a._inputElement=s.first)}},hostAttrs:[1,"mat-mdc-checkbox"],hostVars:16,hostBindings:function(o,a){o&2&&(Vn("id",a.id),ve("tabindex",null)("aria-label",null)("aria-labelledby",null),Yt(a.color?"mat-"+a.color:"mat-accent"),ie("_mat-animation-noopable",a._animationsDisabled)("mdc-checkbox--disabled",a.disabled)("mat-mdc-checkbox-disabled",a.disabled)("mat-mdc-checkbox-checked",a.checked)("mat-mdc-checkbox-disabled-interactive",a.disabledInteractive))},inputs:{ariaLabel:[0,"aria-label","ariaLabel"],ariaLabelledby:[0,"aria-labelledby","ariaLabelledby"],ariaDescribedby:[0,"aria-describedby","ariaDescribedby"],ariaExpanded:[2,"aria-expanded","ariaExpanded",T],ariaControls:[0,"aria-controls","ariaControls"],ariaOwns:[0,"aria-owns","ariaOwns"],id:"id",required:[2,"required","required",T],labelPosition:"labelPosition",name:"name",value:"value",disableRipple:[2,"disableRipple","disableRipple",T],tabIndex:[2,"tabIndex","tabIndex",i=>i==null?void 0:bt(i)],color:"color",disabledInteractive:[2,"disabledInteractive","disabledInteractive",T],checked:[2,"checked","checked",T],disabled:[2,"disabled","disabled",T],indeterminate:[2,"indeterminate","indeterminate",T]},outputs:{change:"change",indeterminateChange:"indeterminateChange"},exportAs:["matCheckbox"],features:[_e([{provide:yo,useExisting:at(()=>t),multi:!0},{provide:lr,useExisting:t,multi:!0}]),Le],ngContentSelectors:r,decls:15,vars:23,consts:[["checkbox",""],["input",""],["label",""],["mat-internal-form-field","",3,"click","labelPosition","for"],[1,"mdc-checkbox"],["aria-hidden","true",1,"mat-mdc-checkbox-touch-target"],["type","checkbox",1,"mdc-checkbox__native-control",3,"blur","click","change","checked","indeterminate","disabled","id","required","tabIndex"],["aria-hidden","true",1,"mdc-checkbox__ripple"],["aria-hidden","true",1,"mdc-checkbox__background"],["focusable","false","viewBox","0 0 24 24",1,"mdc-checkbox__checkmark"],["fill","none","d","M1.73,12.91 8.1,19.28 22.79,4.59",1,"mdc-checkbox__checkmark-path"],[1,"mdc-checkbox__mixedmark"],["mat-ripple","","aria-hidden","true",1,"mat-mdc-checkbox-ripple","mat-focus-indicator",3,"matRippleTrigger","matRippleDisabled","matRippleCentered"],[1,"mat-internal-form-field-label","mdc-label"]],template:function(o,a){if(o&1&&(De(),b(0,"label",3),ge("click",function(l){return a._preventBubblingFromLabel(l)}),b(1,"span",4,0),ye(3,"span",5),b(4,"input",6,1),ge("blur",function(){return a._onBlur()})("click",function(){return a._onInputClick()})("change",function(l){return a._onInteractionEvent(l)}),h(),ye(6,"span",7),b(7,"span",8),ni(),b(8,"svg",9),ye(9,"path",10),h(),pd(),ye(10,"span",11),h(),ye(11,"span",12),h(),b(12,"span",13,2),q(14),h()()),o&2){let s=mt(2);he("labelPosition",a.labelPosition)("for",a.inputId),_(4),ie("mdc-checkbox--selected",a.checked),he("checked",a.checked)("indeterminate",a.indeterminate)("disabled",a.disabled&&!a.disabledInteractive)("id",a.inputId)("required",a.required)("tabIndex",a.disabled&&!a.disabledInteractive?-1:a.tabIndex),ve("aria-label",a.ariaLabel||null)("aria-labelledby",a.ariaLabelledby)("aria-describedby",a.ariaDescribedby)("aria-checked",a.indeterminate?"mixed":null)("aria-controls",a.ariaControls)("aria-disabled",a.disabled&&a.disabledInteractive?!0:null)("aria-expanded",a.ariaExpanded)("aria-owns",a.ariaOwns)("name",a.name)("value",a.value),_(7),he("matRippleTrigger",s)("matRippleDisabled",a.disableRipple||a.disabled)("matRippleCentered",!0)}},dependencies:[go,$E],styles:[`.mdc-checkbox {
  display: inline-block;
  position: relative;
  flex: 0 0 18px;
  box-sizing: content-box;
  width: 18px;
  height: 18px;
  line-height: 0;
  white-space: nowrap;
  cursor: pointer;
  vertical-align: bottom;
  padding: calc((var(--%NS%mat-checkbox-state-layer-size, 40px) - 18px) / 2);
  margin: calc((var(--%NS%mat-checkbox-state-layer-size, 40px) - var(--%NS%mat-checkbox-state-layer-size, 40px)) / 2);
}
.mdc-checkbox:hover > .mdc-checkbox__ripple {
  opacity: var(--%NS%mat-checkbox-unselected-hover-state-layer-opacity, var(--%NS%mat-sys-hover-state-layer-opacity));
  background-color: var(--%NS%mat-checkbox-unselected-hover-state-layer-color, var(--%NS%mat-sys-on-surface));
}
.mdc-checkbox:hover > .mat-mdc-checkbox-ripple > .mat-ripple-element {
  background-color: var(--%NS%mat-checkbox-unselected-hover-state-layer-color, var(--%NS%mat-sys-on-surface));
}
.mdc-checkbox .mdc-checkbox__native-control:focus + .mdc-checkbox__ripple {
  opacity: var(--%NS%mat-checkbox-unselected-focus-state-layer-opacity, var(--%NS%mat-sys-focus-state-layer-opacity));
  background-color: var(--%NS%mat-checkbox-unselected-focus-state-layer-color, var(--%NS%mat-sys-on-surface));
}
.mdc-checkbox .mdc-checkbox__native-control:focus ~ .mat-mdc-checkbox-ripple .mat-ripple-element {
  background-color: var(--%NS%mat-checkbox-unselected-focus-state-layer-color, var(--%NS%mat-sys-on-surface));
}
.mdc-checkbox:active > .mdc-checkbox__native-control + .mdc-checkbox__ripple {
  opacity: var(--%NS%mat-checkbox-unselected-pressed-state-layer-opacity, var(--%NS%mat-sys-pressed-state-layer-opacity));
  background-color: var(--%NS%mat-checkbox-unselected-pressed-state-layer-color, var(--%NS%mat-sys-primary));
}
.mdc-checkbox:active > .mdc-checkbox__native-control ~ .mat-mdc-checkbox-ripple .mat-ripple-element {
  background-color: var(--%NS%mat-checkbox-unselected-pressed-state-layer-color, var(--%NS%mat-sys-primary));
}
.mdc-checkbox:hover > .mdc-checkbox__native-control:checked + .mdc-checkbox__ripple {
  opacity: var(--%NS%mat-checkbox-selected-hover-state-layer-opacity, var(--%NS%mat-sys-hover-state-layer-opacity));
  background-color: var(--%NS%mat-checkbox-selected-hover-state-layer-color, var(--%NS%mat-sys-primary));
}
.mdc-checkbox:hover > .mdc-checkbox__native-control:checked ~ .mat-mdc-checkbox-ripple .mat-ripple-element {
  background-color: var(--%NS%mat-checkbox-selected-hover-state-layer-color, var(--%NS%mat-sys-primary));
}
.mdc-checkbox .mdc-checkbox__native-control:focus:checked + .mdc-checkbox__ripple {
  opacity: var(--%NS%mat-checkbox-selected-focus-state-layer-opacity, var(--%NS%mat-sys-focus-state-layer-opacity));
  background-color: var(--%NS%mat-checkbox-selected-focus-state-layer-color, var(--%NS%mat-sys-primary));
}
.mdc-checkbox .mdc-checkbox__native-control:focus:checked ~ .mat-mdc-checkbox-ripple .mat-ripple-element {
  background-color: var(--%NS%mat-checkbox-selected-focus-state-layer-color, var(--%NS%mat-sys-primary));
}
.mdc-checkbox:active > .mdc-checkbox__native-control:checked + .mdc-checkbox__ripple {
  opacity: var(--%NS%mat-checkbox-selected-pressed-state-layer-opacity, var(--%NS%mat-sys-pressed-state-layer-opacity));
  background-color: var(--%NS%mat-checkbox-selected-pressed-state-layer-color, var(--%NS%mat-sys-on-surface));
}
.mdc-checkbox:active > .mdc-checkbox__native-control:checked ~ .mat-mdc-checkbox-ripple .mat-ripple-element {
  background-color: var(--%NS%mat-checkbox-selected-pressed-state-layer-color, var(--%NS%mat-sys-on-surface));
}
.mdc-checkbox--disabled.mat-mdc-checkbox-disabled-interactive .mdc-checkbox .mdc-checkbox__native-control ~ .mat-mdc-checkbox-ripple .mat-ripple-element,
.mdc-checkbox--disabled.mat-mdc-checkbox-disabled-interactive .mdc-checkbox .mdc-checkbox__native-control + .mdc-checkbox__ripple {
  background-color: var(--%NS%mat-checkbox-unselected-hover-state-layer-color, var(--%NS%mat-sys-on-surface));
}
.mdc-checkbox .mdc-checkbox__native-control {
  position: absolute;
  margin: 0;
  padding: 0;
  opacity: 0;
  cursor: inherit;
  z-index: 1;
  width: var(--%NS%mat-checkbox-state-layer-size, 40px);
  height: var(--%NS%mat-checkbox-state-layer-size, 40px);
  top: calc((var(--%NS%mat-checkbox-state-layer-size, 40px) - var(--%NS%mat-checkbox-state-layer-size, 40px)) / 2);
  right: calc((var(--%NS%mat-checkbox-state-layer-size, 40px) - var(--%NS%mat-checkbox-state-layer-size, 40px)) / 2);
  left: calc((var(--%NS%mat-checkbox-state-layer-size, 40px) - var(--%NS%mat-checkbox-state-layer-size, 40px)) / 2);
}

.mdc-checkbox--disabled {
  cursor: default;
  pointer-events: none;
}

.mdc-checkbox__background {
  display: inline-flex;
  position: absolute;
  align-items: center;
  justify-content: center;
  box-sizing: border-box;
  width: 18px;
  height: 18px;
  border: 2px solid currentColor;
  border-radius: 2px;
  background-color: transparent;
  pointer-events: none;
  will-change: background-color, border-color;
  transition: background-color 90ms cubic-bezier(0.4, 0, 0.6, 1), border-color 90ms cubic-bezier(0.4, 0, 0.6, 1);
  -webkit-print-color-adjust: exact;
  color-adjust: exact;
  border-color: var(--%NS%mat-checkbox-unselected-icon-color, var(--%NS%mat-sys-on-surface-variant));
  top: calc((var(--%NS%mat-checkbox-state-layer-size, 40px) - 18px) / 2);
  left: calc((var(--%NS%mat-checkbox-state-layer-size, 40px) - 18px) / 2);
}

.mdc-checkbox__native-control:enabled:checked ~ .mdc-checkbox__background,
.mdc-checkbox__native-control:enabled:indeterminate ~ .mdc-checkbox__background {
  border-color: var(--%NS%mat-checkbox-selected-icon-color, var(--%NS%mat-sys-primary));
  background-color: var(--%NS%mat-checkbox-selected-icon-color, var(--%NS%mat-sys-primary));
}

.mdc-checkbox--disabled .mdc-checkbox__background {
  border-color: var(--%NS%mat-checkbox-disabled-unselected-icon-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 38%, transparent));
}
@media (forced-colors: active) {
  .mdc-checkbox--disabled .mdc-checkbox__background {
    border-color: GrayText;
  }
}

.mdc-checkbox__native-control:disabled:checked ~ .mdc-checkbox__background,
.mdc-checkbox__native-control:disabled:indeterminate ~ .mdc-checkbox__background {
  background-color: var(--%NS%mat-checkbox-disabled-selected-icon-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 38%, transparent));
  border-color: transparent;
}
@media (forced-colors: active) {
  .mdc-checkbox__native-control:disabled:checked ~ .mdc-checkbox__background,
  .mdc-checkbox__native-control:disabled:indeterminate ~ .mdc-checkbox__background {
    border-color: GrayText;
  }
}

.mdc-checkbox:hover > .mdc-checkbox__native-control:not(:checked) ~ .mdc-checkbox__background,
.mdc-checkbox:hover > .mdc-checkbox__native-control:not(:indeterminate) ~ .mdc-checkbox__background {
  border-color: var(--%NS%mat-checkbox-unselected-hover-icon-color, var(--%NS%mat-sys-on-surface));
  background-color: transparent;
}

.mdc-checkbox:hover > .mdc-checkbox__native-control:checked ~ .mdc-checkbox__background,
.mdc-checkbox:hover > .mdc-checkbox__native-control:indeterminate ~ .mdc-checkbox__background {
  border-color: var(--%NS%mat-checkbox-selected-hover-icon-color, var(--%NS%mat-sys-primary));
  background-color: var(--%NS%mat-checkbox-selected-hover-icon-color, var(--%NS%mat-sys-primary));
}

.mdc-checkbox__native-control:focus:focus:not(:checked) ~ .mdc-checkbox__background,
.mdc-checkbox__native-control:focus:focus:not(:indeterminate) ~ .mdc-checkbox__background {
  border-color: var(--%NS%mat-checkbox-unselected-focus-icon-color, var(--%NS%mat-sys-on-surface));
}

.mdc-checkbox__native-control:focus:focus:checked ~ .mdc-checkbox__background,
.mdc-checkbox__native-control:focus:focus:indeterminate ~ .mdc-checkbox__background {
  border-color: var(--%NS%mat-checkbox-selected-focus-icon-color, var(--%NS%mat-sys-primary));
  background-color: var(--%NS%mat-checkbox-selected-focus-icon-color, var(--%NS%mat-sys-primary));
}

.mdc-checkbox--disabled.mat-mdc-checkbox-disabled-interactive .mdc-checkbox:hover > .mdc-checkbox__native-control ~ .mdc-checkbox__background,
.mdc-checkbox--disabled.mat-mdc-checkbox-disabled-interactive .mdc-checkbox .mdc-checkbox__native-control:focus ~ .mdc-checkbox__background,
.mdc-checkbox--disabled.mat-mdc-checkbox-disabled-interactive .mdc-checkbox__background {
  border-color: var(--%NS%mat-checkbox-disabled-unselected-icon-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 38%, transparent));
}
@media (forced-colors: active) {
  .mdc-checkbox--disabled.mat-mdc-checkbox-disabled-interactive .mdc-checkbox:hover > .mdc-checkbox__native-control ~ .mdc-checkbox__background,
  .mdc-checkbox--disabled.mat-mdc-checkbox-disabled-interactive .mdc-checkbox .mdc-checkbox__native-control:focus ~ .mdc-checkbox__background,
  .mdc-checkbox--disabled.mat-mdc-checkbox-disabled-interactive .mdc-checkbox__background {
    border-color: GrayText;
  }
}
.mdc-checkbox--disabled.mat-mdc-checkbox-disabled-interactive .mdc-checkbox__native-control:checked ~ .mdc-checkbox__background,
.mdc-checkbox--disabled.mat-mdc-checkbox-disabled-interactive .mdc-checkbox__native-control:indeterminate ~ .mdc-checkbox__background {
  background-color: var(--%NS%mat-checkbox-disabled-selected-icon-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 38%, transparent));
  border-color: transparent;
}

.mdc-checkbox__checkmark {
  position: absolute;
  top: 0;
  right: 0;
  bottom: 0;
  left: 0;
  width: 100%;
  opacity: 0;
  transition: opacity 180ms cubic-bezier(0.4, 0, 0.6, 1);
  color: var(--%NS%mat-checkbox-selected-checkmark-color, var(--%NS%mat-sys-on-primary));
}
@media (forced-colors: active) {
  .mdc-checkbox__checkmark {
    color: CanvasText;
  }
}

.mdc-checkbox--disabled .mdc-checkbox__checkmark, .mdc-checkbox--disabled.mat-mdc-checkbox-disabled-interactive .mdc-checkbox__checkmark {
  color: var(--%NS%mat-checkbox-disabled-selected-checkmark-color, var(--%NS%mat-sys-surface));
}
@media (forced-colors: active) {
  .mdc-checkbox--disabled .mdc-checkbox__checkmark, .mdc-checkbox--disabled.mat-mdc-checkbox-disabled-interactive .mdc-checkbox__checkmark {
    color: GrayText;
  }
}

.mdc-checkbox__checkmark-path {
  transition: stroke-dashoffset 180ms cubic-bezier(0.4, 0, 0.6, 1);
  stroke: currentColor;
  stroke-width: 3.12px;
  stroke-dashoffset: 29.7833385;
  stroke-dasharray: 29.7833385;
}

.mdc-checkbox__mixedmark {
  width: 100%;
  height: 0;
  transform: scaleX(0) rotate(0deg);
  border-width: 1px;
  border-style: solid;
  opacity: 0;
  transition: opacity 90ms cubic-bezier(0.4, 0, 0.6, 1), transform 90ms cubic-bezier(0.4, 0, 0.6, 1);
  border-color: var(--%NS%mat-checkbox-selected-checkmark-color, var(--%NS%mat-sys-on-primary));
}
@media (forced-colors: active) {
  .mdc-checkbox__mixedmark {
    margin: 0 1px;
  }
}

.mdc-checkbox--disabled .mdc-checkbox__mixedmark, .mdc-checkbox--disabled.mat-mdc-checkbox-disabled-interactive .mdc-checkbox__mixedmark {
  border-color: var(--%NS%mat-checkbox-disabled-selected-checkmark-color, var(--%NS%mat-sys-surface));
}
@media (forced-colors: active) {
  .mdc-checkbox--disabled .mdc-checkbox__mixedmark, .mdc-checkbox--disabled.mat-mdc-checkbox-disabled-interactive .mdc-checkbox__mixedmark {
    border-color: GrayText;
  }
}

.mdc-checkbox--anim-unchecked-checked .mdc-checkbox__background,
.mdc-checkbox--anim-unchecked-indeterminate .mdc-checkbox__background,
.mdc-checkbox--anim-checked-unchecked .mdc-checkbox__background,
.mdc-checkbox--anim-indeterminate-unchecked .mdc-checkbox__background {
  animation-duration: 180ms;
  animation-timing-function: linear;
}

.mdc-checkbox--anim-unchecked-checked .mdc-checkbox__checkmark-path {
  animation: mdc-checkbox-unchecked-checked-checkmark-path 180ms linear;
  transition: none;
}

.mdc-checkbox--anim-unchecked-indeterminate .mdc-checkbox__mixedmark {
  animation: mdc-checkbox-unchecked-indeterminate-mixedmark 90ms linear;
  transition: none;
}

.mdc-checkbox--anim-checked-unchecked .mdc-checkbox__checkmark-path {
  animation: mdc-checkbox-checked-unchecked-checkmark-path 90ms linear;
  transition: none;
}

.mdc-checkbox--anim-checked-indeterminate .mdc-checkbox__checkmark {
  animation: mdc-checkbox-checked-indeterminate-checkmark 90ms linear;
  transition: none;
}
.mdc-checkbox--anim-checked-indeterminate .mdc-checkbox__mixedmark {
  animation: mdc-checkbox-checked-indeterminate-mixedmark 90ms linear;
  transition: none;
}

.mdc-checkbox--anim-indeterminate-checked .mdc-checkbox__checkmark {
  animation: mdc-checkbox-indeterminate-checked-checkmark 500ms linear;
  transition: none;
}
.mdc-checkbox--anim-indeterminate-checked .mdc-checkbox__mixedmark {
  animation: mdc-checkbox-indeterminate-checked-mixedmark 500ms linear;
  transition: none;
}

.mdc-checkbox--anim-indeterminate-unchecked .mdc-checkbox__mixedmark {
  animation: mdc-checkbox-indeterminate-unchecked-mixedmark 300ms linear;
  transition: none;
}

.mdc-checkbox__native-control:checked ~ .mdc-checkbox__background,
.mdc-checkbox__native-control:indeterminate ~ .mdc-checkbox__background {
  transition: border-color 90ms cubic-bezier(0, 0, 0.2, 1), background-color 90ms cubic-bezier(0, 0, 0.2, 1);
}
.mdc-checkbox__native-control:checked ~ .mdc-checkbox__background > .mdc-checkbox__checkmark > .mdc-checkbox__checkmark-path,
.mdc-checkbox__native-control:indeterminate ~ .mdc-checkbox__background > .mdc-checkbox__checkmark > .mdc-checkbox__checkmark-path {
  stroke-dashoffset: 0;
}

.mdc-checkbox__native-control:checked ~ .mdc-checkbox__background > .mdc-checkbox__checkmark {
  transition: opacity 180ms cubic-bezier(0, 0, 0.2, 1), transform 180ms cubic-bezier(0, 0, 0.2, 1);
  opacity: 1;
}
.mdc-checkbox__native-control:checked ~ .mdc-checkbox__background > .mdc-checkbox__mixedmark {
  transform: scaleX(1) rotate(-45deg);
}

.mdc-checkbox__native-control:indeterminate ~ .mdc-checkbox__background > .mdc-checkbox__checkmark {
  transform: rotate(45deg);
  opacity: 0;
  transition: opacity 90ms cubic-bezier(0.4, 0, 0.6, 1), transform 90ms cubic-bezier(0.4, 0, 0.6, 1);
}
.mdc-checkbox__native-control:indeterminate ~ .mdc-checkbox__background > .mdc-checkbox__mixedmark {
  transform: scaleX(1) rotate(0deg);
  opacity: 1;
}

@keyframes mdc-checkbox-unchecked-checked-checkmark-path {
  0%, 50% {
    stroke-dashoffset: 29.7833385;
  }
  50% {
    animation-timing-function: cubic-bezier(0, 0, 0.2, 1);
  }
  100% {
    stroke-dashoffset: 0;
  }
}
@keyframes mdc-checkbox-unchecked-indeterminate-mixedmark {
  0%, 68.2% {
    transform: scaleX(0);
  }
  68.2% {
    animation-timing-function: cubic-bezier(0, 0, 0, 1);
  }
  100% {
    transform: scaleX(1);
  }
}
@keyframes mdc-checkbox-checked-unchecked-checkmark-path {
  from {
    animation-timing-function: cubic-bezier(0.4, 0, 1, 1);
    opacity: 1;
    stroke-dashoffset: 0;
  }
  to {
    opacity: 0;
    stroke-dashoffset: -29.7833385;
  }
}
@keyframes mdc-checkbox-checked-indeterminate-checkmark {
  from {
    animation-timing-function: cubic-bezier(0, 0, 0.2, 1);
    transform: rotate(0deg);
    opacity: 1;
  }
  to {
    transform: rotate(45deg);
    opacity: 0;
  }
}
@keyframes mdc-checkbox-indeterminate-checked-checkmark {
  from {
    animation-timing-function: cubic-bezier(0.14, 0, 0, 1);
    transform: rotate(45deg);
    opacity: 0;
  }
  to {
    transform: rotate(360deg);
    opacity: 1;
  }
}
@keyframes mdc-checkbox-checked-indeterminate-mixedmark {
  from {
    animation-timing-function: cubic-bezier(0, 0, 0.2, 1);
    transform: rotate(-45deg);
    opacity: 0;
  }
  to {
    transform: rotate(0deg);
    opacity: 1;
  }
}
@keyframes mdc-checkbox-indeterminate-checked-mixedmark {
  from {
    animation-timing-function: cubic-bezier(0.14, 0, 0, 1);
    transform: rotate(0deg);
    opacity: 1;
  }
  to {
    transform: rotate(315deg);
    opacity: 0;
  }
}
@keyframes mdc-checkbox-indeterminate-unchecked-mixedmark {
  0% {
    animation-timing-function: linear;
    transform: scaleX(1);
    opacity: 1;
  }
  32.8%, 100% {
    transform: scaleX(0);
    opacity: 0;
  }
}
.mat-mdc-checkbox {
  display: inline-block;
  position: relative;
  -webkit-tap-highlight-color: transparent;
}
.mat-mdc-checkbox._mat-animation-noopable > .mat-internal-form-field > .mdc-checkbox > .mat-mdc-checkbox-touch-target,
.mat-mdc-checkbox._mat-animation-noopable > .mat-internal-form-field > .mdc-checkbox > .mdc-checkbox__native-control,
.mat-mdc-checkbox._mat-animation-noopable > .mat-internal-form-field > .mdc-checkbox > .mdc-checkbox__ripple,
.mat-mdc-checkbox._mat-animation-noopable > .mat-internal-form-field > .mdc-checkbox > .mat-mdc-checkbox-ripple::before,
.mat-mdc-checkbox._mat-animation-noopable > .mat-internal-form-field > .mdc-checkbox > .mdc-checkbox__background,
.mat-mdc-checkbox._mat-animation-noopable > .mat-internal-form-field > .mdc-checkbox > .mdc-checkbox__background > .mdc-checkbox__checkmark,
.mat-mdc-checkbox._mat-animation-noopable > .mat-internal-form-field > .mdc-checkbox > .mdc-checkbox__background > .mdc-checkbox__checkmark > .mdc-checkbox__checkmark-path,
.mat-mdc-checkbox._mat-animation-noopable > .mat-internal-form-field > .mdc-checkbox > .mdc-checkbox__background > .mdc-checkbox__mixedmark {
  transition: none !important;
  animation: none !important;
}
.mat-mdc-checkbox label {
  cursor: pointer;
}
.mat-mdc-checkbox .mat-internal-form-field {
  color: var(--%NS%mat-checkbox-label-text-color, var(--%NS%mat-sys-on-surface));
  font-family: var(--%NS%mat-checkbox-label-text-font, var(--%NS%mat-sys-body-medium-font));
  line-height: var(--%NS%mat-checkbox-label-text-line-height, var(--%NS%mat-sys-body-medium-line-height));
  font-size: var(--%NS%mat-checkbox-label-text-size, var(--%NS%mat-sys-body-medium-size));
  letter-spacing: var(--%NS%mat-checkbox-label-text-tracking, var(--%NS%mat-sys-body-medium-tracking));
  font-weight: var(--%NS%mat-checkbox-label-text-weight, var(--%NS%mat-sys-body-medium-weight));
}
.mat-mdc-checkbox.mat-mdc-checkbox-disabled.mat-mdc-checkbox-disabled-interactive {
  pointer-events: auto;
}
.mat-mdc-checkbox.mat-mdc-checkbox-disabled.mat-mdc-checkbox-disabled-interactive input {
  cursor: default;
}
.mat-mdc-checkbox.mat-mdc-checkbox-disabled label {
  cursor: default;
}
.mat-mdc-checkbox.mat-mdc-checkbox-disabled .mat-internal-form-field-label {
  color: var(--%NS%mat-checkbox-disabled-label-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 38%, transparent));
}
@media (forced-colors: active) {
  .mat-mdc-checkbox.mat-mdc-checkbox-disabled .mat-internal-form-field-label {
    color: GrayText;
  }
}
.mat-mdc-checkbox .mat-internal-form-field-label:empty {
  display: none;
}
.mat-mdc-checkbox .mdc-checkbox__ripple {
  opacity: 0;
}

.mat-mdc-checkbox .mat-mdc-checkbox-ripple,
.mdc-checkbox__ripple {
  top: 0;
  left: 0;
  right: 0;
  bottom: 0;
  position: absolute;
  border-radius: 50%;
  pointer-events: none;
}
.mat-mdc-checkbox .mat-mdc-checkbox-ripple:not(:empty),
.mdc-checkbox__ripple:not(:empty) {
  transform: translateZ(0);
}

.mat-mdc-checkbox-ripple .mat-ripple-element {
  opacity: 0.1;
}

.mat-mdc-checkbox-touch-target {
  position: absolute;
  top: 50%;
  left: 50%;
  height: var(--%NS%mat-checkbox-touch-target-size, 48px);
  width: var(--%NS%mat-checkbox-touch-target-size, 48px);
  transform: translate(-50%, -50%);
  display: var(--%NS%mat-checkbox-touch-target-display, block);
}

.mat-mdc-checkbox .mat-mdc-checkbox-ripple::before {
  border-radius: 50%;
}

.mdc-checkbox__native-control:focus-visible ~ .mat-focus-indicator::before {
  content: "";
}
`],encapsulation:2})})()}return t})(),Lf=(()=>{class t{static \u0275fac=function(r){return new(r||t)};static \u0275mod=j({type:t});static \u0275inj=L({imports:[Ql,xe]})}return t})();var Vf=class{firstName="";lastName="";email="";username="";password="";confirmPassword="";ssn="";acceptTerms=!1};function yP(t,n){t&1&&(b(0,"mat-error"),x(1,"Etunimen pit\xE4\xE4 olla v\xE4hint\xE4\xE4n 2 merkki\xE4 ja sis\xE4lt\xE4\xE4 vain kirjaimia."),h())}function _P(t,n){t&1&&(b(0,"mat-error"),x(1,"Sukunimen pit\xE4\xE4 olla v\xE4hint\xE4\xE4n 2 merkki\xE4 ja sis\xE4lt\xE4\xE4 vain kirjaimia."),h())}function xP(t,n){t&1&&(b(0,"mat-error"),x(1,"Sy\xF6t\xE4 oikeanmuotoinen s\xE4hk\xF6postiosoite."),h())}function CP(t,n){t&1&&(b(0,"mat-error"),x(1,"K\xE4ytt\xE4j\xE4tunnuksen pit\xE4\xE4 olla v\xE4hint\xE4\xE4n 6 merkki\xE4."),h())}function wP(t,n){t&1&&(b(0,"mat-error"),x(1,"Salasanan pit\xE4\xE4 olla v\xE4hint\xE4\xE4n 10 merkki\xE4 ja sis\xE4lt\xE4\xE4 numeroita sek\xE4 ison kirjaimen."),h())}function SP(t,n){t&1&&(b(0,"mat-error"),x(1,"Salasanat eiv\xE4t t\xE4sm\xE4\xE4."),h())}function EP(t,n){t&1&&(b(0,"mat-error"),x(1,"Sy\xF6t\xE4 voimassa oleva suomalainen henkil\xF6tunnus (esim. 010101-123A)."),h())}function DP(t,n){if(t&1){let e=qt();b(0,"form",13,0),ge("ngSubmit",function(){qe(e);let i=z();return Ye(i.onSubmit())}),b(2,"mat-form-field",14)(3,"mat-label"),x(4,"Etunimi"),h(),b(5,"input",15,1),Je(),Xt("ngModelChange",function(i){qe(e);let o=z();return fn(o.person.firstName,i)||(o.person.firstName=i),Ye(i)}),h(),B(7,yP,2,0,"mat-error"),h(),b(8,"mat-form-field",14)(9,"mat-label"),x(10,"Sukunimi"),h(),b(11,"input",16,2),Je(),Xt("ngModelChange",function(i){qe(e);let o=z();return fn(o.person.lastName,i)||(o.person.lastName=i),Ye(i)}),h(),B(13,_P,2,0,"mat-error"),h(),b(14,"mat-form-field",14)(15,"mat-label"),x(16,"S\xE4hk\xF6posti"),h(),b(17,"input",17,3),Je(),Xt("ngModelChange",function(i){qe(e);let o=z();return fn(o.person.email,i)||(o.person.email=i),Ye(i)}),h(),B(19,xP,2,0,"mat-error"),h(),b(20,"mat-form-field",14)(21,"mat-label"),x(22,"K\xE4ytt\xE4j\xE4tunnus"),h(),b(23,"input",18,4),Je(),Xt("ngModelChange",function(i){qe(e);let o=z();return fn(o.person.username,i)||(o.person.username=i),Ye(i)}),h(),B(25,CP,2,0,"mat-error"),h(),b(26,"mat-form-field",14)(27,"mat-label"),x(28,"Salasana"),h(),b(29,"input",19,5),Je(),Xt("ngModelChange",function(i){qe(e);let o=z();return fn(o.person.password,i)||(o.person.password=i),Ye(i)}),h(),B(31,wP,2,0,"mat-error"),h(),b(32,"mat-form-field",14)(33,"mat-label"),x(34,"Vahvista salasana"),h(),b(35,"input",20,6),Je(),Xt("ngModelChange",function(i){qe(e);let o=z();return fn(o.person.confirmPassword,i)||(o.person.confirmPassword=i),Ye(i)}),h(),B(37,SP,2,0,"mat-error"),h(),b(38,"mat-form-field",14)(39,"mat-label"),x(40,"Henkil\xF6tunnus (HETU)"),h(),b(41,"input",21,7),Je(),Xt("ngModelChange",function(i){qe(e);let o=z();return fn(o.person.ssn,i)||(o.person.ssn=i),Ye(i)}),h(),B(43,EP,2,0,"mat-error"),h(),b(44,"div",22)(45,"mat-checkbox",23,8),Je(),Xt("ngModelChange",function(i){qe(e);let o=z();return fn(o.person.acceptTerms,i)||(o.person.acceptTerms=i),Ye(i)}),x(47," Hyv\xE4ksyn k\xE4ytt\xF6ehdot "),h()(),b(48,"button",24),x(49," Rekister\xF6idy "),h()()}if(t&2){let e=mt(1),r=mt(6),i=mt(12),o=mt(18),a=mt(24),s=mt(30),l=mt(36),c=mt(42),d=z();_(5),Zt("ngModel",d.person.firstName),et(),_(2),U(r.invalid&&r.touched?7:-1),_(4),Zt("ngModel",d.person.lastName),et(),_(2),U(i.invalid&&i.touched?13:-1),_(4),Zt("ngModel",d.person.email),et(),_(2),U(o.invalid&&o.touched?19:-1),_(4),Zt("ngModel",d.person.username),et(),_(2),U(a.invalid&&a.touched?25:-1),_(4),Zt("ngModel",d.person.password),et(),_(2),U(s.invalid&&s.touched?31:-1),_(4),Zt("ngModel",d.person.confirmPassword),he("pattern",d.person.password),et(),_(2),U(l.invalid&&l.touched?37:-1),_(4),Zt("ngModel",d.person.ssn),et(),_(2),U(c.invalid&&c.touched?43:-1),_(2),Zt("ngModel",d.person.acceptTerms),et(),_(3),he("disabled",e.invalid||d.person.password!==d.person.confirmPassword)}}function IP(t,n){if(t&1&&(b(0,"div",12)(1,"h3"),x(2,"Rekister\xF6inti onnistui!"),h(),b(3,"p"),x(4),h()()),t&2){let e=z();_(4),oa("Tiedot tallennettu k\xE4ytt\xE4j\xE4lle: ",e.person.firstName," ",e.person.lastName," (",e.person.username,")")}}var jf=class t{person=new Vf;submitted=!1;onSubmit(){this.submitted=!0}static \u0275fac=function(e){return new(e||t)};static \u0275cmp=k({type:t,selectors:[["app-registration"]],decls:8,vars:1,consts:[["regForm","ngForm"],["firstName","ngModel"],["lastName","ngModel"],["email","ngModel"],["username","ngModel"],["password","ngModel"],["confirmPassword","ngModel"],["ssn","ngModel"],["acceptTerms","ngModel"],[1,"registration-container"],[1,"registration-card"],[1,"mt-3"],[1,"success-message"],[3,"ngSubmit"],["appearance","outline",1,"full-width"],["matInput","","name","firstName","required","","minlength","2","pattern","^[a-zA-Z\xE5\xE4\xF6\xC5\xC4\xD6-]+$",3,"ngModelChange","ngModel"],["matInput","","name","lastName","required","","minlength","2","pattern","^[a-zA-Z\xE5\xE4\xF6\xC5\xC4\xD6-]+$",3,"ngModelChange","ngModel"],["matInput","","type","email","name","email","required","","email","",3,"ngModelChange","ngModel"],["matInput","","name","username","required","","minlength","6",3,"ngModelChange","ngModel"],["matInput","","type","password","name","password","required","","minlength","10","pattern","^(?=.*[0-9])(?=.*[A-Z\xC5\xC4\xD6]).{10,}$",3,"ngModelChange","ngModel"],["matInput","","type","password","name","confirmPassword","required","",3,"ngModelChange","ngModel","pattern"],["matInput","","name","ssn","required","","pattern","^(0[1-9]|[12][0-9]|3[01])(0[1-9]|1[0-2])[0-9]{2}[-+A-D][0-9]{3}[0-9A-FHJ-NPR-Y]$","placeholder","010101-123A",3,"ngModelChange","ngModel"],[1,"checkbox-container","my-3"],["name","acceptTerms","required","",3,"ngModelChange","ngModel"],["mat-raised-button","","color","primary","type","submit",1,"full-width",3,"disabled"]],template:function(e,r){e&1&&(b(0,"div",9)(1,"mat-card",10)(2,"mat-card-header")(3,"mat-card-title"),x(4,"Rekister\xF6idy"),h()(),b(5,"mat-card-content",11),B(6,DP,50,17,"form")(7,IP,5,3,"div",12),h()()()),e&2&&(_(6),U(r.submitted?7:6))},dependencies:[Jt,Rf,Af,bi,Ra,Tf,kf,tv,nv,ev,ql,_o,hi,ui,mi,pi,fi,Un,vi,jr,Kl,ja,Va,Lf,Ql,sr,ar],styles:[".registration-container[_ngcontent-%COMP%]{display:flex;justify-content:center;margin-top:30px;margin-bottom:30px}.registration-card[_ngcontent-%COMP%]{width:100%;max-width:500px;padding:16px}.full-width[_ngcontent-%COMP%]{width:100%;margin-bottom:10px}.checkbox-container[_ngcontent-%COMP%]{display:flex;align-items:center}.success-message[_ngcontent-%COMP%]{text-align:center;padding:20px;color:#2e7d32}"]})};function MP(t,n){t&1&&(b(0,"mat-error"),x(1,"Etunimen pit\xE4\xE4 olla v\xE4hint\xE4\xE4n 2 merkki\xE4 ja sis\xE4lt\xE4\xE4 vain kirjaimia."),h())}function kP(t,n){t&1&&(b(0,"mat-error"),x(1,"Sukunimen pit\xE4\xE4 olla v\xE4hint\xE4\xE4n 2 merkki\xE4 ja sis\xE4lt\xE4\xE4 vain kirjaimia."),h())}function NP(t,n){t&1&&(b(0,"mat-error"),x(1,"Sy\xF6t\xE4 oikeanmuotoinen s\xE4hk\xF6postiosoite."),h())}function TP(t,n){t&1&&(b(0,"mat-error"),x(1,"K\xE4ytt\xE4j\xE4tunnuksen pit\xE4\xE4 olla v\xE4hint\xE4\xE4n 6 merkki\xE4."),h())}function AP(t,n){t&1&&(b(0,"mat-error"),x(1,"Salasanan pit\xE4\xE4 olla v\xE4hint\xE4\xE4n 10 merkki\xE4 ja sis\xE4lt\xE4\xE4 numeroita sek\xE4 ison kirjaimen."),h())}function RP(t,n){t&1&&(b(0,"mat-error"),x(1,"Salasanat eiv\xE4t t\xE4sm\xE4\xE4."),h())}function OP(t,n){t&1&&(b(0,"mat-error"),x(1,"Sy\xF6t\xE4 voimassa oleva suomalainen henkil\xF6tunnus (esim. 010101-123A)."),h())}function FP(t,n){if(t&1){let e=qt();b(0,"form",5),ge("ngSubmit",function(){qe(e);let i=z();return Ye(i.onSubmit())}),b(1,"mat-form-field",6)(2,"mat-label"),x(3,"Etunimi"),h(),b(4,"input",7),Je(),h(),B(5,MP,2,0,"mat-error"),h(),b(6,"mat-form-field",6)(7,"mat-label"),x(8,"Sukunimi"),h(),b(9,"input",8),Je(),h(),B(10,kP,2,0,"mat-error"),h(),b(11,"mat-form-field",6)(12,"mat-label"),x(13,"S\xE4hk\xF6posti"),h(),b(14,"input",9),Je(),h(),B(15,NP,2,0,"mat-error"),h(),b(16,"mat-form-field",6)(17,"mat-label"),x(18,"K\xE4ytt\xE4j\xE4tunnus"),h(),b(19,"input",10),Je(),h(),B(20,TP,2,0,"mat-error"),h(),b(21,"mat-form-field",6)(22,"mat-label"),x(23,"Salasana"),h(),b(24,"input",11),Je(),h(),B(25,AP,2,0,"mat-error"),h(),b(26,"mat-form-field",6)(27,"mat-label"),x(28,"Vahvista salasana"),h(),b(29,"input",12),Je(),h(),B(30,RP,2,0,"mat-error"),h(),b(31,"mat-form-field",6)(32,"mat-label"),x(33,"Henkil\xF6tunnus (HETU)"),h(),b(34,"input",13),Je(),h(),B(35,OP,2,0,"mat-error"),h(),b(36,"div",14)(37,"mat-checkbox",15),Je(),x(38," Hyv\xE4ksyn k\xE4ytt\xF6ehdot "),h()(),b(39,"button",16),x(40," Rekister\xF6idy "),h()()}if(t&2){let e=z();he("formGroup",e.registrationForm),_(4),et(),_(),U(e.f.firstName.invalid&&e.f.firstName.touched?5:-1),_(4),et(),_(),U(e.f.lastName.invalid&&e.f.lastName.touched?10:-1),_(4),et(),_(),U(e.f.email.invalid&&e.f.email.touched?15:-1),_(4),et(),_(),U(e.f.username.invalid&&e.f.username.touched?20:-1),_(4),et(),_(),U(e.f.password.invalid&&e.f.password.touched?25:-1),_(4),et(),_(),U((e.f.confirmPassword.touched||e.f.password.touched)&&e.registrationForm.hasError("passwordMismatch")?30:-1),_(4),et(),_(),U(e.f.ssn.invalid&&e.f.ssn.touched?35:-1),_(2),et(),_(2),he("disabled",e.registrationForm.invalid)}}function PP(t,n){if(t&1&&(b(0,"div",4)(1,"h3"),x(2,"Rekister\xF6inti onnistui!"),h(),b(3,"p"),x(4),h()()),t&2){let e=z();_(4),oa("Tiedot tallennettu k\xE4ytt\xE4j\xE4lle: ",e.f.firstName.value," ",e.f.lastName.value," (",e.f.username.value,")")}}function LP(t){let n=t.get("password"),e=t.get("confirmPassword");return!n||!e||n.value===e.value?null:{passwordMismatch:!0}}var Bf=class t{constructor(n){this.fb=n;this.registrationForm=this.fb.group({firstName:["",[$e.required,$e.minLength(2),$e.pattern("^[a-zA-Z\xE5\xE4\xF6\xC5\xC4\xD6-]+$")]],lastName:["",[$e.required,$e.minLength(2),$e.pattern("^[a-zA-Z\xE5\xE4\xF6\xC5\xC4\xD6-]+$")]],email:["",[$e.required,$e.email]],username:["",[$e.required,$e.minLength(6)]],password:["",[$e.required,$e.minLength(10),$e.pattern("^(?=.*[0-9])(?=.*[A-Z\xC5\xC4\xD6]).{10,}$")]],confirmPassword:["",[$e.required]],ssn:["",[$e.required,$e.pattern("^(0[1-9]|[12][0-9]|3[01])(0[1-9]|1[0-2])[0-9]{2}[-+A-D][0-9]{3}[0-9A-FHJ-NPR-Y]$")]],acceptTerms:[!1,[$e.requiredTrue]]},{validators:LP})}fb;registrationForm;submitted=!1;get f(){return this.registrationForm.controls}onSubmit(){this.registrationForm.valid&&(this.submitted=!0)}static \u0275fac=function(e){return new(e||t)(R(wE))};static \u0275cmp=k({type:t,selectors:[["app-reactive-registration"]],decls:8,vars:1,consts:[[1,"registration-container"],[1,"registration-card"],[1,"mt-3"],[3,"formGroup"],[1,"success-message"],[3,"ngSubmit","formGroup"],["appearance","outline",1,"full-width"],["matInput","","formControlName","firstName"],["matInput","","formControlName","lastName"],["matInput","","type","email","formControlName","email"],["matInput","","formControlName","username"],["matInput","","type","password","formControlName","password"],["matInput","","type","password","formControlName","confirmPassword"],["matInput","","formControlName","ssn","placeholder","010101-123A"],[1,"checkbox-container","my-3"],["formControlName","acceptTerms"],["mat-raised-button","","color","primary","type","submit",1,"full-width",3,"disabled"]],template:function(e,r){e&1&&(b(0,"div",0)(1,"mat-card",1)(2,"mat-card-header")(3,"mat-card-title"),x(4,"Reaktiivinen rekister\xF6inti"),h()(),b(5,"mat-card-content",2),B(6,FP,41,9,"form",3)(7,PP,5,3,"div",4),h()()()),e&2&&(_(6),U(r.submitted?7:6))},dependencies:[Jt,SE,Af,bi,Ra,Tf,xo,iv,hi,ui,mi,pi,fi,Un,vi,jr,Kl,ja,Va,Lf,Ql,sr,ar],styles:[".registration-container[_ngcontent-%COMP%]{display:flex;justify-content:center;margin-top:30px;margin-bottom:30px}.registration-card[_ngcontent-%COMP%]{width:100%;max-width:500px;padding:16px}.full-width[_ngcontent-%COMP%]{width:100%;margin-bottom:10px}.checkbox-container[_ngcontent-%COMP%]{display:flex;align-items:center}.success-message[_ngcontent-%COMP%]{text-align:center;padding:20px;color:#2e7d32}"]})};var Jl=(()=>{class t{_listeners=[];notify(e,r){for(let i of this._listeners)i(e,r)}listen(e){return this._listeners.push(e),()=>{this._listeners=this._listeners.filter(r=>e!==r)}}ngOnDestroy(){this._listeners=[]}static \u0275fac=function(r){return new(r||t)};static \u0275prov=M({token:t,factory:t.\u0275fac})}return t})();var pv=new v("CdkAccordion"),GE=(()=>{class t{_stateChanges=new D;_openCloseAllActions=new D;id=f(tt).getId("cdk-accordion-");multi=!1;openAll(){this.multi&&this._openCloseAllActions.next(!0)}closeAll(){this._openCloseAllActions.next(!1)}ngOnChanges(e){this._stateChanges.next(e)}ngOnDestroy(){this._stateChanges.complete(),this._openCloseAllActions.complete()}static \u0275fac=function(r){return new(r||t)};static \u0275dir=I({type:t,selectors:[["cdk-accordion"],["","cdkAccordion",""]],inputs:{multi:[2,"multi","multi",T]},exportAs:["cdkAccordion"],features:[_e([{provide:pv,useExisting:t}]),Le]})}return t})(),qE=(()=>{class t{accordion=f(pv,{optional:!0,skipSelf:!0});_changeDetectorRef=f(Ve);_expansionDispatcher=f(Jl);_openCloseAllSubscription=be.EMPTY;closed=new F;opened=new F;destroyed=new F;expandedChange=new F;id=f(tt).getId("cdk-accordion-child-");get expanded(){return this._expanded}set expanded(e){if(this._expanded!==e){if(this._expanded=e,this.expandedChange.emit(e),e){this.opened.emit();let r=this.accordion?this.accordion.id:this.id;this._expansionDispatcher.notify(this.id,r)}else this.closed.emit();this._changeDetectorRef.markForCheck()}}_expanded=!1;get disabled(){return this._disabled()}set disabled(e){this._disabled.set(e)}_disabled=Z(!1);_removeUniqueSelectionListener=()=>{};ngOnInit(){this._removeUniqueSelectionListener=this._expansionDispatcher.listen((e,r)=>{this.accordion&&!this.accordion.multi&&this.accordion.id===r&&this.id!==e&&(this.expanded=!1)}),this.accordion&&(this._openCloseAllSubscription=this._subscribeToOpenCloseAllActions())}ngOnDestroy(){this.opened.complete(),this.closed.complete(),this.destroyed.emit(),this.destroyed.complete(),this._removeUniqueSelectionListener(),this._openCloseAllSubscription.unsubscribe()}toggle(){this.disabled||(this.expanded=!this.expanded)}close(){this.disabled||(this.expanded=!1)}open(){this.disabled||(this.expanded=!0)}_subscribeToOpenCloseAllActions(){return this.accordion._openCloseAllActions.subscribe(e=>{this.disabled||(this.expanded=e)})}static \u0275fac=function(r){return new(r||t)};static \u0275dir=I({type:t,selectors:[["cdk-accordion-item"],["","cdkAccordionItem",""]],inputs:{expanded:[2,"expanded","expanded",T],disabled:[2,"disabled","disabled",T]},outputs:{closed:"closed",opened:"opened",destroyed:"destroyed",expandedChange:"expandedChange"},exportAs:["cdkAccordionItem"],features:[_e([{provide:pv,useValue:void 0}])]})}return t})(),YE=(()=>{class t{static \u0275fac=function(r){return new(r||t)};static \u0275mod=j({type:t});static \u0275inj=L({})}return t})();var ec=class{_multiple;_emitChanges;compareWith;_selection=new Set;_deselectedToEmit=[];_selectedToEmit=[];_selected=null;get selected(){return this._selected||(this._selected=Array.from(this._selection.values())),this._selected}changed=new D;bulk={select:n=>this._select(n),deselect:n=>this._deselect(n),setSelection:n=>this._setSelection(n)};constructor(n=!1,e,r=!0,i){this._multiple=n,this._emitChanges=r,this.compareWith=i,e&&e.length&&(n?e.forEach(o=>this._markSelected(o)):this._markSelected(e[0]),this._selectedToEmit.length=0)}select(...n){return this._select(n)}deselect(...n){return this._deselect(n)}setSelection(...n){return this._setSelection(n)}toggle(n){return this.isSelected(n)?this.deselect(n):this.select(n)}clear(n=!0){this._unmarkAll();let e=this._hasQueuedChanges();return n&&this._emitChangeEvent(),e}isSelected(n){return this._selection.has(this._getConcreteValue(n))}isEmpty(){return this._selection.size===0}hasValue(){return!this.isEmpty()}sort(n){this._multiple&&this.selected&&this._selected.sort(n)}isMultipleSelection(){return this._multiple}_select(n){this._verifyValueAssignment(n),n.forEach(r=>this._markSelected(r));let e=this._hasQueuedChanges();return this._emitChangeEvent(),e}_deselect(n){this._verifyValueAssignment(n),n.forEach(r=>this._unmarkSelected(r));let e=this._hasQueuedChanges();return this._emitChangeEvent(),e}_setSelection(n){this._verifyValueAssignment(n);let e=this.selected,r=new Set(n.map(o=>this._getConcreteValue(o)));n.forEach(o=>this._markSelected(o)),e.filter(o=>!r.has(this._getConcreteValue(o,r))).forEach(o=>this._unmarkSelected(o));let i=this._hasQueuedChanges();return this._emitChangeEvent(),i}_emitChangeEvent(){this._selected=null,(this._selectedToEmit.length||this._deselectedToEmit.length)&&(this.changed.next({source:this,added:this._selectedToEmit,removed:this._deselectedToEmit}),this._deselectedToEmit=[],this._selectedToEmit=[])}_markSelected(n){n=this._getConcreteValue(n),this.isSelected(n)||(this._multiple||this._unmarkAll(),this.isSelected(n)||this._selection.add(n),this._emitChanges&&this._selectedToEmit.push(n))}_unmarkSelected(n){n=this._getConcreteValue(n),this.isSelected(n)&&(this._selection.delete(n),this._emitChanges&&this._deselectedToEmit.push(n))}_unmarkAll(){this.isEmpty()||this._selection.forEach(n=>this._unmarkSelected(n))}_verifyValueAssignment(n){n.length>1&&this._multiple}_hasQueuedChanges(){return!!(this._deselectedToEmit.length||this._selectedToEmit.length)}_getConcreteValue(n,e){if(this.compareWith){e=e??this._selection;for(let r of e)if(this.compareWith(n,r))return r;return n}else return n}};var tc=class{_attachedHost=null;attach(n){return this._attachedHost=n,n.attach(this)}detach(){let n=this._attachedHost;n!=null&&(this._attachedHost=null,n.detach())}get isAttached(){return this._attachedHost!=null}setAttachedHost(n){this._attachedHost=n}},hv=class extends tc{component;viewContainerRef;injector;projectableNodes;bindings;directives;constructor(n,e,r,i,o,a){super(),this.component=n,this.viewContainerRef=e,this.injector=r,this.projectableNodes=i,this.bindings=o||null,this.directives=a||null}},Co=class extends tc{templateRef;viewContainerRef;context;injector;constructor(n,e,r,i){super(),this.templateRef=n,this.viewContainerRef=e,this.context=r,this.injector=i}get origin(){return this.templateRef.elementRef}attach(n,e=this.context){return this.context=e,super.attach(n)}detach(){return this.context=void 0,super.detach()}},gv=class extends tc{element;constructor(n){super(),this.element=n instanceof V?n.nativeElement:n}},Uf=class{_attachedPortal=null;_disposeFn=null;_isDisposed=!1;hasAttached(){return!!this._attachedPortal}attach(n){if(n instanceof hv)return this._attachedPortal=n,this.attachComponentPortal(n);if(n instanceof Co)return this._attachedPortal=n,this.attachTemplatePortal(n);if(this.attachDomPortal&&n instanceof gv)return this._attachedPortal=n,this.attachDomPortal(n)}attachDomPortal=null;detach(){this._attachedPortal&&(this._attachedPortal.setAttachedHost(null),this._attachedPortal=null),this._invokeDisposeFn()}dispose(){this.hasAttached()&&this.detach(),this._invokeDisposeFn(),this._isDisposed=!0}setDisposeFn(n){this._disposeFn=n}_invokeDisposeFn(){this._disposeFn&&(this._disposeFn(),this._disposeFn=null)}},Hf=class extends Uf{outletElement;_appRef;_defaultInjector;constructor(n,e,r){super(),this.outletElement=n,this._appRef=e,this._defaultInjector=r}attachComponentPortal(n){let e;if(n.viewContainerRef){let r=n.injector||n.viewContainerRef.injector,i=r.get(Qn,null,{optional:!0})||void 0;e=n.viewContainerRef.createComponent(n.component,{index:n.viewContainerRef.length,injector:r,ngModuleRef:i,projectableNodes:n.projectableNodes||void 0,bindings:n.bindings||void 0,directives:n.directives||void 0}),this.setDisposeFn(()=>e.destroy())}else{let r=this._appRef,i=n.injector||this._defaultInjector||pe.NULL,o=i.get(Re,r.injector);e=fu(n.component,{elementInjector:i,environmentInjector:o,projectableNodes:n.projectableNodes||void 0,bindings:n.bindings||void 0,directives:n.directives||void 0}),r.attachView(e.hostView),this.setDisposeFn(()=>{r.viewCount>0&&r.detachView(e.hostView),e.destroy()})}return this.outletElement.appendChild(this._getComponentRootNode(e)),this._attachedPortal=n,e}attachTemplatePortal(n){let e=n.viewContainerRef,r=e.createEmbeddedView(n.templateRef,n.context,{injector:n.injector});return r.rootNodes.forEach(i=>this.outletElement.appendChild(i)),r.detectChanges(),this.setDisposeFn(()=>{let i=e.indexOf(r);i!==-1&&e.remove(i)}),this._attachedPortal=n,r}attachDomPortal=n=>{let e=n.element;e.parentNode;let r=this.outletElement.ownerDocument.createComment("dom-portal");e.parentNode.insertBefore(r,e),this.outletElement.appendChild(e),this._attachedPortal=n,super.setDisposeFn(()=>{r.parentNode&&r.parentNode.replaceChild(e,r)})};dispose(){super.dispose(),this.outletElement.remove()}_getComponentRootNode(n){return n.hostView.rootNodes[0]}};var KE=(()=>{class t extends Uf{_moduleRef=f(Qn,{optional:!0});_document=f(K);_viewContainerRef=f(Ot);_isInitialized=!1;_attachedRef=null;get portal(){return this._attachedPortal}set portal(e){this.hasAttached()&&!e&&!this._isInitialized||(this.hasAttached()&&super.detach(),e&&super.attach(e),this._attachedPortal=e||null)}attached=new F;get attachedRef(){return this._attachedRef}ngOnInit(){this._isInitialized=!0}ngOnDestroy(){super.dispose(),this._attachedRef=this._attachedPortal=null}attachComponentPortal(e){e.setAttachedHost(this);let r=e.viewContainerRef!=null?e.viewContainerRef:this._viewContainerRef,i=r.createComponent(e.component,{index:r.length,injector:e.injector||r.injector,projectableNodes:e.projectableNodes||void 0,ngModuleRef:this._moduleRef||void 0,bindings:e.bindings||void 0,directives:e.directives||void 0});return r!==this._viewContainerRef&&this._insertContent(i.hostView.rootNodes[0]),super.setDisposeFn(()=>i.destroy()),this._attachedPortal=e,this._attachedRef=i,this.attached.emit(i),i}attachTemplatePortal(e){e.setAttachedHost(this);let r=this._viewContainerRef.createEmbeddedView(e.templateRef,e.context,{injector:e.injector});return super.setDisposeFn(()=>this._viewContainerRef.clear()),this._attachedPortal=e,this._attachedRef=r,this.attached.emit(r),r}attachDomPortal=e=>{let r=e.element;r.parentNode;let i=this._document.createComment("dom-portal");e.setAttachedHost(this),r.parentNode.insertBefore(i,r),this._insertContent(r),this._attachedPortal=e,super.setDisposeFn(()=>i.parentNode?.replaceChild(r,i))};_insertContent(e){let r=this._viewContainerRef.element.nativeElement;r.nodeType===r.ELEMENT_NODE?r.appendChild(e):r.parentNode?.insertBefore(e,r)}static \u0275fac=(()=>{let e;return function(i){return(e||(e=Gt(t)))(i||t)}})();static \u0275dir=I({type:t,selectors:[["","cdkPortalOutlet",""]],inputs:{portal:[0,"cdkPortalOutlet","portal"]},outputs:{attached:"attached"},exportAs:["cdkPortalOutlet"],features:[Be]})}return t})(),zf=(()=>{class t{static \u0275fac=function(r){return new(r||t)};static \u0275mod=j({type:t});static \u0275inj=L({})}return t})();var bv=new v("MAT_ACCORDION"),ZE=new v("MAT_EXPANSION_PANEL"),VP=(()=>{class t{_template=f(sn);_expansionPanel=f(ZE,{optional:!0});static \u0275fac=function(r){return new(r||t)};static \u0275dir=I({type:t,selectors:[["ng-template","matExpansionPanelContent",""]]})}return t})(),XE=new v("MAT_EXPANSION_PANEL_DEFAULT_OPTIONS"),vv=(()=>{class t extends qE{_viewContainerRef=f(Ot);_animationsDisabled=_t();_document=f(K);_ngZone=f(A);_elementRef=f(V);_renderer=f(Te);_cleanupTransitionEnd;get hideToggle(){return this._hideToggle||this.accordion&&this.accordion.hideToggle}set hideToggle(e){this._hideToggle=e}_hideToggle=!1;get togglePosition(){return this._togglePosition||this.accordion&&this.accordion.togglePosition}set togglePosition(e){this._togglePosition=e}_togglePosition;afterExpand=new F;afterCollapse=new F;_inputChanges=new D;accordion=f(bv,{optional:!0,skipSelf:!0});_lazyContent;_body;_bodyWrapper;_portal;_headerId=f(tt).getId("mat-expansion-panel-header-");constructor(){super();let e=f(XE,{optional:!0});this._expansionDispatcher=f(Jl),e&&(this.hideToggle=e.hideToggle)}_hasSpacing(){return this.accordion?this.expanded&&this.accordion.displayMode==="default":!1}_getExpandedState(){return this.expanded?"expanded":"collapsed"}toggle(){this.expanded=!this.expanded}close(){this.expanded=!1}open(){this.expanded=!0}ngAfterContentInit(){this._lazyContent&&this._lazyContent._expansionPanel===this&&this.opened.pipe(gn(null),we(()=>this.expanded&&!this._portal),Wt(1)).subscribe(()=>{this._portal=new Co(this._lazyContent._template,this._viewContainerRef)}),this._setupAnimationEvents()}ngOnChanges(e){this._inputChanges.next(e)}ngOnDestroy(){super.ngOnDestroy(),this._cleanupTransitionEnd?.(),this._inputChanges.complete()}_containsFocus(){if(this._body){let e=this._document.activeElement,r=this._body.nativeElement;return e===r||r.contains(e)}return!1}_transitionEndListener=({target:e,propertyName:r})=>{e===this._bodyWrapper?.nativeElement&&r==="grid-template-rows"&&this._ngZone.run(()=>{this.expanded?this.afterExpand.emit():this.afterCollapse.emit()})};_setupAnimationEvents(){this._ngZone.runOutsideAngular(()=>{this._animationsDisabled?(this.opened.subscribe(()=>this._ngZone.run(()=>this.afterExpand.emit())),this.closed.subscribe(()=>this._ngZone.run(()=>this.afterCollapse.emit()))):setTimeout(()=>{let e=this._elementRef.nativeElement;this._cleanupTransitionEnd=this._renderer.listen(e,"transitionend",this._transitionEndListener),e.classList.add("mat-expansion-panel-animations-enabled")},200)})}static \u0275fac=function(r){return new(r||t)};static \u0275cmp=(function(){let e=["body"],r=["bodyWrapper"],i=[[["mat-expansion-panel-header"]],"*",[["mat-action-row"]]],o=["mat-expansion-panel-header","*","mat-action-row"];function a(s,l){}return k({type:t,selectors:[["mat-expansion-panel"]],contentQueries:function(l,c,d){if(l&1&&Et(d,VP,5),l&2){let u;J(u=ee())&&(c._lazyContent=u.first)}},viewQuery:function(l,c){if(l&1&&Dt(e,5)(r,5),l&2){let d;J(d=ee())&&(c._body=d.first),J(d=ee())&&(c._bodyWrapper=d.first)}},hostAttrs:[1,"mat-expansion-panel"],hostVars:4,hostBindings:function(l,c){l&2&&ie("mat-expanded",c.expanded)("mat-expansion-panel-spacing",c._hasSpacing())},inputs:{hideToggle:[2,"hideToggle","hideToggle",T],togglePosition:"togglePosition"},outputs:{afterExpand:"afterExpand",afterCollapse:"afterCollapse"},exportAs:["matExpansionPanel"],features:[_e([{provide:bv,useValue:void 0},{provide:ZE,useExisting:t}]),Be,Le],ngContentSelectors:o,decls:9,vars:4,consts:[["bodyWrapper",""],["body",""],[1,"mat-expansion-panel-content-wrapper"],["role","region",1,"mat-expansion-panel-content",3,"id"],[1,"mat-expansion-panel-body"],[3,"cdkPortalOutlet"]],template:function(l,c){l&1&&(De(i),q(0),b(1,"div",2,0)(3,"div",3,1)(5,"div",4),q(6,1),cn(7,a,0,0,"ng-template",5),h(),q(8,2),h()()),l&2&&(_(),ve("inert",c.expanded?null:""),_(2),he("id",c.id),ve("aria-labelledby",c._headerId),_(4),he("cdkPortalOutlet",c._portal))},dependencies:[KE],styles:[`.mat-expansion-panel {
  box-sizing: content-box;
  display: block;
  margin: 0;
  overflow: hidden;
}
.mat-expansion-panel.mat-expansion-panel-animations-enabled {
  transition: margin 225ms cubic-bezier(0.4, 0, 0.2, 1), box-shadow 280ms cubic-bezier(0.4, 0, 0.2, 1);
}
.mat-expansion-panel {
  position: relative;
  background: var(--%NS%mat-expansion-container-background-color, var(--%NS%mat-sys-surface));
  color: var(--%NS%mat-expansion-container-text-color, var(--%NS%mat-sys-on-surface));
  border-radius: var(--%NS%mat-expansion-container-shape, 12px);
}
.mat-expansion-panel:not([class*=mat-elevation-z]) {
  box-shadow: var(--%NS%mat-expansion-container-elevation-shadow, 0px 3px 1px -2px rgba(0, 0, 0, 0.2), 0px 2px 2px 0px rgba(0, 0, 0, 0.14), 0px 1px 5px 0px rgba(0, 0, 0, 0.12));
}
.mat-accordion .mat-expansion-panel:not(.mat-expanded), .mat-accordion .mat-expansion-panel:not(.mat-expansion-panel-spacing) {
  border-radius: 0;
}
.mat-accordion .mat-expansion-panel:first-of-type {
  border-top-right-radius: var(--%NS%mat-expansion-container-shape, 12px);
  border-top-left-radius: var(--%NS%mat-expansion-container-shape, 12px);
}
.mat-accordion .mat-expansion-panel:last-of-type {
  border-bottom-right-radius: var(--%NS%mat-expansion-container-shape, 12px);
  border-bottom-left-radius: var(--%NS%mat-expansion-container-shape, 12px);
}
@media (forced-colors: active) {
  .mat-expansion-panel {
    outline: solid 1px;
  }
}

.mat-expansion-panel-content-wrapper {
  display: grid;
  grid-template-rows: 0fr;
  grid-template-columns: 100%;
}
.mat-expansion-panel-animations-enabled .mat-expansion-panel-content-wrapper {
  transition: grid-template-rows 225ms cubic-bezier(0.4, 0, 0.2, 1);
}
.mat-expansion-panel.mat-expanded > .mat-expansion-panel-content-wrapper {
  grid-template-rows: 1fr;
}
@supports not (grid-template-rows: 0fr) {
  .mat-expansion-panel-content-wrapper {
    height: 0;
  }
  .mat-expansion-panel.mat-expanded > .mat-expansion-panel-content-wrapper {
    height: auto;
  }
}
@media print {
  .mat-expansion-panel-content-wrapper {
    height: 0;
  }
  .mat-expansion-panel.mat-expanded > .mat-expansion-panel-content-wrapper {
    height: auto;
  }
}

.mat-expansion-panel-content {
  display: flex;
  flex-direction: column;
  overflow: visible;
  min-height: 0;
  visibility: hidden;
}
.mat-expansion-panel-animations-enabled .mat-expansion-panel-content {
  transition: visibility 190ms linear;
}
.mat-expansion-panel.mat-expanded > .mat-expansion-panel-content-wrapper > .mat-expansion-panel-content {
  visibility: visible;
}
.mat-expansion-panel-content {
  font-family: var(--%NS%mat-expansion-container-text-font, var(--%NS%mat-sys-body-large-font));
  font-size: var(--%NS%mat-expansion-container-text-size, var(--%NS%mat-sys-body-large-size));
  font-weight: var(--%NS%mat-expansion-container-text-weight, var(--%NS%mat-sys-body-large-weight));
  line-height: var(--%NS%mat-expansion-container-text-line-height, var(--%NS%mat-sys-body-large-line-height));
  letter-spacing: var(--%NS%mat-expansion-container-text-tracking, var(--%NS%mat-sys-body-large-tracking));
}

.mat-expansion-panel-body {
  padding: 0 24px 16px;
}

.mat-expansion-panel-spacing {
  margin: 16px 0;
}
.mat-accordion > .mat-expansion-panel-spacing:first-child, .mat-accordion > *:first-child:not(.mat-expansion-panel) .mat-expansion-panel-spacing {
  margin-top: 0;
}
.mat-accordion > .mat-expansion-panel-spacing:last-child, .mat-accordion > *:last-child:not(.mat-expansion-panel) .mat-expansion-panel-spacing {
  margin-bottom: 0;
}

.mat-action-row {
  border-top-style: solid;
  border-top-width: 1px;
  display: flex;
  flex-direction: row;
  justify-content: flex-end;
  padding: 16px 8px 16px 24px;
  border-top-color: var(--%NS%mat-expansion-actions-divider-color, var(--%NS%mat-sys-outline));
}
.mat-action-row .mat-button-base,
.mat-action-row .mat-mdc-button-base {
  margin-left: 8px;
}
[dir=rtl] .mat-action-row .mat-button-base,
[dir=rtl] .mat-action-row .mat-mdc-button-base {
  margin-left: 0;
  margin-right: 8px;
}
`],encapsulation:2})})()}return t})();var yv=(()=>{class t{panel=f(vv,{host:!0});_element=f(V);_focusMonitor=f(Al);_changeDetectorRef=f(Ve);_parentChangeSubscription=be.EMPTY;constructor(){f(yt).load(or);let e=this.panel,r=f(XE,{optional:!0}),i=f(new Sn("tabindex"),{optional:!0}),o=e.accordion?e.accordion._stateChanges.pipe(we(a=>!!(a.hideToggle||a.togglePosition))):Ge;this.tabIndex=parseInt(i||"")||0,this._parentChangeSubscription=fr(e.opened,e.closed,o,e._inputChanges.pipe(we(a=>!!(a.hideToggle||a.disabled||a.togglePosition)))).subscribe(()=>this._changeDetectorRef.markForCheck()),e.closed.pipe(we(()=>e._containsFocus())).subscribe(()=>this._focusMonitor.focusVia(this._element,"program")),r&&(this.expandedHeight=r.expandedHeight,this.collapsedHeight=r.collapsedHeight)}expandedHeight;collapsedHeight;tabIndex=0;get disabled(){return this.panel.disabled}_toggle(){this.disabled||this.panel.toggle()}_isExpanded(){return this.panel.expanded}_getExpandedState(){return this.panel._getExpandedState()}_getPanelId(){return this.panel.id}_getTogglePosition(){return this.panel.togglePosition}_showToggle(){return!this.panel.hideToggle&&!this.panel.disabled}_getHeaderHeight(){let e=this._isExpanded();return e&&this.expandedHeight?this.expandedHeight:!e&&this.collapsedHeight?this.collapsedHeight:null}_keydown(e){switch(e.keyCode){case 32:case 13:Mn(e)||(e.preventDefault(),this._toggle());break;default:this.panel.accordion&&this.panel.accordion._handleHeaderKeydown(e);return}}focus(e,r){e?this._focusMonitor.focusVia(this._element,e,r):this._element.nativeElement.focus(r)}ngAfterViewInit(){this._focusMonitor.monitor(this._element).subscribe(e=>{e&&this.panel.accordion&&this.panel.accordion._handleHeaderFocus(this)})}ngOnDestroy(){this._parentChangeSubscription.unsubscribe(),this._focusMonitor.stopMonitoring(this._element)}static \u0275fac=function(r){return new(r||t)};static \u0275cmp=(function(){let e=[[["mat-panel-title"]],[["mat-panel-description"]],"*"],r=["mat-panel-title","mat-panel-description","*"];function i(o,a){o&1&&(We(0,"span",1),ni(),We(1,"svg",2),wn(2,"path",3),Ke()())}return k({type:t,selectors:[["mat-expansion-panel-header"]],hostAttrs:["role","button",1,"mat-expansion-panel-header","mat-focus-indicator"],hostVars:13,hostBindings:function(a,s){a&1&&ge("click",function(){return s._toggle()})("keydown",function(c){return s._keydown(c)}),a&2&&(ve("id",s.panel._headerId)("tabindex",s.disabled?-1:s.tabIndex)("aria-controls",s._getPanelId())("aria-expanded",s._isExpanded())("aria-disabled",s.panel.disabled),eo("height",s._getHeaderHeight()),ie("mat-expanded",s._isExpanded())("mat-expansion-toggle-indicator-after",s._getTogglePosition()==="after")("mat-expansion-toggle-indicator-before",s._getTogglePosition()==="before"))},inputs:{expandedHeight:"expandedHeight",collapsedHeight:"collapsedHeight",tabIndex:[2,"tabIndex","tabIndex",o=>o==null?0:bt(o)]},ngContentSelectors:r,decls:5,vars:3,consts:[[1,"mat-content"],[1,"mat-expansion-indicator"],["xmlns","http://www.w3.org/2000/svg","viewBox","0 -960 960 960","aria-hidden","true","focusable","false"],["d","M480-345 240-585l56-56 184 184 184-184 56 56-240 240Z"]],template:function(a,s){a&1&&(De(e),We(0,"span",0),q(1),q(2,1),q(3,2),Ke(),B(4,i,3,0,"span",1)),a&2&&(ie("mat-content-hide-toggle",!s._showToggle()),_(4),U(s._showToggle()?4:-1))},styles:[`.mat-expansion-panel-header {
  display: flex;
  flex-direction: row;
  align-items: center;
  padding: 0 24px;
  border-radius: inherit;
  outline: 0;
}
.mat-expansion-panel-animations-enabled .mat-expansion-panel-header {
  transition: height 225ms cubic-bezier(0.4, 0, 0.2, 1);
}
.mat-expansion-panel-header::before {
  border-radius: inherit;
}
.mat-expansion-panel-header {
  height: var(--%NS%mat-expansion-header-collapsed-state-height, 48px);
  font-family: var(--%NS%mat-expansion-header-text-font, var(--%NS%mat-sys-title-medium-font));
  font-size: var(--%NS%mat-expansion-header-text-size, var(--%NS%mat-sys-title-medium-size));
  font-weight: var(--%NS%mat-expansion-header-text-weight, var(--%NS%mat-sys-title-medium-weight));
  line-height: var(--%NS%mat-expansion-header-text-line-height, var(--%NS%mat-sys-title-medium-line-height));
  letter-spacing: var(--%NS%mat-expansion-header-text-tracking, var(--%NS%mat-sys-title-medium-tracking));
}
.mat-expansion-panel-header.mat-expanded {
  height: var(--%NS%mat-expansion-header-expanded-state-height, 64px);
}
.mat-expansion-panel-header[aria-disabled=true] {
  color: var(--%NS%mat-expansion-header-disabled-state-text-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 38%, transparent));
}
.mat-expansion-panel-header:not([aria-disabled=true]) {
  cursor: pointer;
}
.mat-expansion-panel:not(.mat-expanded) .mat-expansion-panel-header:not([aria-disabled=true]):hover {
  background: var(--%NS%mat-expansion-header-hover-state-layer-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) calc(var(--%NS%mat-sys-hover-state-layer-opacity) * 100%), transparent));
}
@media (hover: none) {
  .mat-expansion-panel:not(.mat-expanded) .mat-expansion-panel-header:not([aria-disabled=true]):hover {
    background: var(--%NS%mat-expansion-container-background-color, var(--%NS%mat-sys-surface));
  }
}
.mat-expansion-panel .mat-expansion-panel-header:not([aria-disabled=true]).cdk-keyboard-focused, .mat-expansion-panel .mat-expansion-panel-header:not([aria-disabled=true]).cdk-program-focused {
  background: var(--%NS%mat-expansion-header-focus-state-layer-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) calc(var(--%NS%mat-sys-focus-state-layer-opacity) * 100%), transparent));
}
.mat-expansion-panel-header._mat-animation-noopable {
  transition: none;
}
.mat-expansion-panel-header.mat-expanded:focus, .mat-expansion-panel-header.mat-expanded:hover {
  background: inherit;
}
.mat-expansion-panel-header.mat-expansion-toggle-indicator-before {
  flex-direction: row-reverse;
}
.mat-expansion-panel-header.mat-expansion-toggle-indicator-before .mat-expansion-indicator {
  margin: 0 16px 0 0;
}
[dir=rtl] .mat-expansion-panel-header.mat-expansion-toggle-indicator-before .mat-expansion-indicator {
  margin: 0 0 0 16px;
}

.mat-content {
  display: flex;
  flex: 1;
  flex-direction: row;
  overflow: hidden;
}
.mat-content.mat-content-hide-toggle {
  margin-right: 8px;
}
[dir=rtl] .mat-content.mat-content-hide-toggle {
  margin-right: 0;
  margin-left: 8px;
}
.mat-expansion-toggle-indicator-before .mat-content.mat-content-hide-toggle {
  margin-left: 24px;
  margin-right: 0;
}
[dir=rtl] .mat-expansion-toggle-indicator-before .mat-content.mat-content-hide-toggle {
  margin-right: 24px;
  margin-left: 0;
}

.mat-expansion-panel-header-title {
  color: var(--%NS%mat-expansion-header-text-color, var(--%NS%mat-sys-on-surface));
}

.mat-expansion-panel-header-title,
.mat-expansion-panel-header-description {
  display: flex;
  flex-grow: 1;
  flex-basis: 0;
  margin-right: 16px;
  align-items: center;
}
[dir=rtl] .mat-expansion-panel-header-title,
[dir=rtl] .mat-expansion-panel-header-description {
  margin-right: 0;
  margin-left: 16px;
}
.mat-expansion-panel-header[aria-disabled=true] .mat-expansion-panel-header-title,
.mat-expansion-panel-header[aria-disabled=true] .mat-expansion-panel-header-description {
  color: inherit;
}

.mat-expansion-panel-header-description {
  flex-grow: 2;
  color: var(--%NS%mat-expansion-header-description-color, var(--%NS%mat-sys-on-surface-variant));
}

.mat-expansion-panel-animations-enabled .mat-expansion-indicator {
  transition: transform 225ms cubic-bezier(0.4, 0, 0.2, 1);
}
.mat-expansion-panel-header.mat-expanded .mat-expansion-indicator {
  transform: rotate(180deg);
}
.mat-expansion-indicator::after {
  border-style: solid;
  border-width: 0 2px 2px 0;
  content: "";
  padding: 3px;
  transform: rotate(45deg);
  vertical-align: middle;
  color: var(--%NS%mat-expansion-header-indicator-color, var(--%NS%mat-sys-on-surface-variant));
  display: var(--%NS%mat-expansion-legacy-header-indicator-display, none);
}
.mat-expansion-indicator svg {
  width: 24px;
  height: 24px;
  margin: 0 -8px;
  vertical-align: middle;
  fill: var(--%NS%mat-expansion-header-indicator-color, var(--%NS%mat-sys-on-surface-variant));
  display: var(--%NS%mat-expansion-header-indicator-display, inline-block);
}

@media (forced-colors: active) {
  .mat-expansion-panel-content {
    border-top: 1px solid;
    border-top-left-radius: 0;
    border-top-right-radius: 0;
  }
}
`],encapsulation:2})})()}return t})(),QE=(()=>{class t{static \u0275fac=function(r){return new(r||t)};static \u0275dir=I({type:t,selectors:[["mat-panel-description"]],hostAttrs:[1,"mat-expansion-panel-header-description"]})}return t})(),JE=(()=>{class t{static \u0275fac=function(r){return new(r||t)};static \u0275dir=I({type:t,selectors:[["mat-panel-title"]],hostAttrs:[1,"mat-expansion-panel-header-title"]})}return t})(),eD=(()=>{class t extends GE{_keyManager;_ownHeaders=new Er;_headers;hideToggle=!1;displayMode="default";togglePosition="after";ngAfterContentInit(){this._headers.changes.pipe(gn(this._headers)).subscribe(e=>{this._ownHeaders.reset(e.filter(r=>r.panel.accordion===this)),this._ownHeaders.notifyOnChanges()}),this._keyManager=new Ol(this._ownHeaders).withWrap().withHomeAndEnd()}_handleHeaderKeydown(e){this._keyManager.onKeydown(e)}_handleHeaderFocus(e){this._keyManager.updateActiveItem(e)}ngOnDestroy(){super.ngOnDestroy(),this._keyManager?.destroy(),this._ownHeaders.destroy()}static \u0275fac=(()=>{let e;return function(i){return(e||(e=Gt(t)))(i||t)}})();static \u0275dir=I({type:t,selectors:[["mat-accordion"]],contentQueries:function(r,i,o){if(r&1&&Et(o,yv,5),r&2){let a;J(a=ee())&&(i._headers=a)}},hostAttrs:[1,"mat-accordion"],hostVars:2,hostBindings:function(r,i){r&2&&ie("mat-accordion-multi",i.multi)},inputs:{hideToggle:[2,"hideToggle","hideToggle",T],displayMode:"displayMode",togglePosition:"togglePosition"},exportAs:["matAccordion"],features:[_e([{provide:bv,useExisting:t}]),Be]})}return t})(),tD=(()=>{class t{static \u0275fac=function(r){return new(r||t)};static \u0275mod=j({type:t});static \u0275inj=L({imports:[YE,zf,xe]})}return t})();var BP=20,_v=(()=>{class t{_ngZone=f(A);_platform=f(Ae);_renderer=f(st).createRenderer(null,null);_cleanupGlobalListener;_scrolled=new D;_scrolledCount=0;scrollContainers=new Map;register(e){this.scrollContainers.has(e)||this.scrollContainers.set(e,e.elementScrolled().subscribe(()=>this._scrolled.next(e)))}deregister(e){let r=this.scrollContainers.get(e);r&&(r.unsubscribe(),this.scrollContainers.delete(e))}scrolled(e=BP){return this._platform.isBrowser?new ne(r=>{this._cleanupGlobalListener||(this._cleanupGlobalListener=this._ngZone.runOutsideAngular(()=>this._renderer.listen("document","scroll",()=>this._scrolled.next())));let i=e>0?this._scrolled.pipe(Lc(e)).subscribe(r):this._scrolled.subscribe(r);return this._scrolledCount++,()=>{i.unsubscribe(),this._scrolledCount--,this._scrolledCount||(this._cleanupGlobalListener?.(),this._cleanupGlobalListener=void 0)}}):G()}ngOnDestroy(){this._cleanupGlobalListener?.(),this._cleanupGlobalListener=void 0,this.scrollContainers.forEach((e,r)=>this.deregister(r)),this._scrolled.complete()}ancestorScrolled(e,r){let i=this.getAncestorScrollContainers(e);return this.scrolled(r).pipe(we(o=>!o||i.indexOf(o)>-1))}getAncestorScrollContainers(e){let r=[];return this.scrollContainers.forEach((i,o)=>{this._targetContainsElement(o,e)&&r.push(o)}),r}_targetContainsElement(e,r){let i=pn(r),o=e.getElementRef().nativeElement;do if(i==o)return!0;while(i=i.parentElement);return!1}static \u0275fac=function(r){return new(r||t)};static \u0275prov=M({token:t,factory:t.\u0275fac})}return t})();var UP=20,wo=(()=>{class t{_platform=f(Ae);_listeners;_viewportSize=null;_change=new D;_document=f(K);constructor(){let e=f(A),r=f(st).createRenderer(null,null);e.runOutsideAngular(()=>{if(this._platform.isBrowser){let i=o=>this._change.next(o);this._listeners=[r.listen("window","resize",i),r.listen("window","orientationchange",i)]}this.change().subscribe(()=>this._viewportSize=null)})}ngOnDestroy(){this._listeners?.forEach(e=>e()),this._change.complete()}getViewportSize(){this._viewportSize||this._updateViewportSize();let e={width:this._viewportSize.width,height:this._viewportSize.height};return this._platform.isBrowser||(this._viewportSize=null),e}getViewportRect(){let e=this.getViewportScrollPosition(),{width:r,height:i}=this.getViewportSize();return{top:e.top,left:e.left,bottom:e.top+i,right:e.left+r,height:i,width:r}}getViewportScrollPosition(){if(!this._platform.isBrowser)return{top:0,left:0};let e=this._document,r=this._getWindow(),i=e.documentElement,o=i.getBoundingClientRect(),a=-o.top||e.body?.scrollTop||r.scrollY||i.scrollTop||0,s=-o.left||e.body?.scrollLeft||r.scrollX||i.scrollLeft||0;return{top:a,left:s}}change(e=UP){return e>0?this._change.pipe(Lc(e)):this._change}_getWindow(){return this._document.defaultView||window}_updateViewportSize(){let e=this._getWindow();this._viewportSize=this._platform.isBrowser?{width:e.innerWidth,height:e.innerHeight}:{width:0,height:0}}static \u0275fac=function(r){return new(r||t)};static \u0275prov=M({token:t,factory:t.\u0275fac})}return t})();var $f=(()=>{class t{static \u0275fac=function(r){return new(r||t)};static \u0275mod=j({type:t});static \u0275inj=L({})}return t})(),xv=(()=>{class t{static \u0275fac=function(r){return new(r||t)};static \u0275mod=j({type:t});static \u0275inj=L({imports:[xe,$f,xe,$f]})}return t})();var nD=IS();function dD(t){return new Wf(t.get(wo),t.get(K))}var Wf=class{_viewportRuler;_previousHTMLStyles={top:"",left:""};_previousScrollPosition;_isEnabled=!1;_document;constructor(n,e){this._viewportRuler=n,this._document=e}attach(){}enable(){if(this._canBeEnabled()){let n=this._document.documentElement;this._previousScrollPosition=this._viewportRuler.getViewportScrollPosition(),this._previousHTMLStyles.left=n.style.left||"",this._previousHTMLStyles.top=n.style.top||"",n.style.left=ot(-this._previousScrollPosition.left),n.style.top=ot(-this._previousScrollPosition.top),n.classList.add("cdk-global-scrollblock"),this._isEnabled=!0}}disable(){if(this._isEnabled){let n=this._document.documentElement,e=this._document.body,r=n.style,i=e.style,o=r.scrollBehavior||"",a=i.scrollBehavior||"";this._isEnabled=!1,r.left=this._previousHTMLStyles.left,r.top=this._previousHTMLStyles.top,n.classList.remove("cdk-global-scrollblock"),nD&&(r.scrollBehavior=i.scrollBehavior="auto"),window.scroll(this._previousScrollPosition.left,this._previousScrollPosition.top),nD&&(r.scrollBehavior=o,i.scrollBehavior=a)}}_canBeEnabled(){if(this._document.documentElement.classList.contains("cdk-global-scrollblock")||this._isEnabled)return!1;let e=this._document.documentElement,r=this._viewportRuler.getViewportSize();return e.scrollHeight>r.height||e.scrollWidth>r.width}};function uD(t,n){return new Gf(t.get(_v),t.get(A),t.get(wo),n)}var Gf=class{_scrollDispatcher;_ngZone;_viewportRuler;_config;_scrollSubscription=null;_overlayRef;_initialScrollPosition;constructor(n,e,r,i){this._scrollDispatcher=n,this._ngZone=e,this._viewportRuler=r,this._config=i}attach(n){this._overlayRef,this._overlayRef=n}enable(){if(this._scrollSubscription)return;let n=this._scrollDispatcher.scrolled(0).pipe(we(e=>!e||!this._overlayRef.overlayElement.contains(e.getElementRef().nativeElement)));this._config&&this._config.threshold&&this._config.threshold>1?(this._initialScrollPosition=this._viewportRuler.getViewportScrollPosition().top,this._scrollSubscription=n.subscribe(()=>{let e=this._viewportRuler.getViewportScrollPosition().top;Math.abs(e-this._initialScrollPosition)>this._config.threshold?this._detach():this._overlayRef.updatePosition()})):this._scrollSubscription=n.subscribe(this._detach)}disable(){this._scrollSubscription&&(this._scrollSubscription.unsubscribe(),this._scrollSubscription=null)}detach(){this.disable(),this._overlayRef=null}_detach=()=>{this.disable(),this._overlayRef.hasAttached()&&this._ngZone.run(()=>this._overlayRef.detach())}};var nc=class{enable(){}disable(){}attach(){}};function wv(t,n){return n.some(e=>{let r=t.bottom<e.top,i=t.top>e.bottom,o=t.right<e.left,a=t.left>e.right;return r||i||o||a})}function rD(t,n){return n.some(e=>{let r=t.top<e.top,i=t.bottom>e.bottom,o=t.left<e.left,a=t.right>e.right;return r||i||o||a})}function ic(t,n){return new qf(t.get(_v),t.get(wo),t.get(A),n)}var qf=class{_scrollDispatcher;_viewportRuler;_ngZone;_config;_scrollSubscription=null;_overlayRef;constructor(n,e,r,i){this._scrollDispatcher=n,this._viewportRuler=e,this._ngZone=r,this._config=i}attach(n){this._overlayRef,this._overlayRef=n}enable(){if(!this._scrollSubscription){let n=this._config?this._config.scrollThrottle:0;this._scrollSubscription=this._scrollDispatcher.scrolled(n).subscribe(()=>{if(this._overlayRef.updatePosition(),this._config&&this._config.autoClose){let e=this._overlayRef.overlayElement.getBoundingClientRect(),{width:r,height:i}=this._viewportRuler.getViewportSize();wv(e,[{width:r,height:i,bottom:i,right:r,top:0,left:0}])&&(this.disable(),this._ngZone.run(()=>this._overlayRef.detach()))}})}}disable(){this._scrollSubscription&&(this._scrollSubscription.unsubscribe(),this._scrollSubscription=null)}detach(){this.disable(),this._overlayRef=null}},fD=(()=>{class t{_injector=f(pe);noop=()=>new nc;close=e=>uD(this._injector,e);block=()=>dD(this._injector);reposition=e=>ic(this._injector,e);static \u0275fac=function(r){return new(r||t)};static \u0275prov=M({token:t,factory:t.\u0275fac})}return t})(),rc=class{positionStrategy;scrollStrategy=new nc;panelClass="";hasBackdrop=!1;backdropClass="cdk-overlay-dark-backdrop";disableAnimations;width;height;minWidth;minHeight;maxWidth;maxHeight;direction;disposeOnNavigation=!1;usePopover;eventPredicate;constructor(n){if(n){let e=Object.keys(n);for(let r of e)n[r]!==void 0&&(this[r]=n[r])}}};var Yf=class{connectionPair;scrollableViewProperties;constructor(n,e){this.connectionPair=n,this.scrollableViewProperties=e}};var mD=(()=>{class t{_attachedOverlays=[];_document=f(K);_isAttached=!1;ngOnDestroy(){this.detach()}add(e){this.remove(e),this._attachedOverlays.push(e)}remove(e){let r=this._attachedOverlays.indexOf(e);r>-1&&this._attachedOverlays.splice(r,1),this._attachedOverlays.length===0&&this.detach()}canReceiveEvent(e,r,i){return i.observers.length<1?!1:e.eventPredicate?e.eventPredicate(r):!0}static \u0275fac=function(r){return new(r||t)};static \u0275prov=M({token:t,factory:t.\u0275fac})}return t})(),pD=(()=>{class t extends mD{_ngZone=f(A);_renderer=f(st).createRenderer(null,null);_cleanupKeydown;add(e){super.add(e),this._isAttached||(this._ngZone.runOutsideAngular(()=>{this._cleanupKeydown=this._renderer.listen("body","keydown",this._keydownListener)}),this._isAttached=!0)}detach(){this._isAttached&&(this._cleanupKeydown?.(),this._isAttached=!1)}_keydownListener=e=>{let r=this._attachedOverlays;for(let i=r.length-1;i>-1;i--){let o=r[i];if(this.canReceiveEvent(o,e,o._keydownEvents)){this._ngZone.run(()=>o._keydownEvents.next(e));break}}};static \u0275fac=function(r){return new(r||t)};static \u0275prov=M({token:t,factory:t.\u0275fac})}return t})(),hD=(()=>{class t extends mD{_platform=f(Ae);_ngZone=f(A);_renderer=f(st).createRenderer(null,null);_cursorOriginalValue;_cursorStyleIsSet=!1;_pointerDownEventTarget=null;_cleanups;add(e){if(super.add(e),!this._isAttached){let r=this._document.body,i={capture:!0},o=this._renderer;this._cleanups=this._ngZone.runOutsideAngular(()=>[o.listen(r,"pointerdown",this._pointerDownListener,i),o.listen(r,"click",this._clickListener,i),o.listen(r,"auxclick",this._clickListener,i),o.listen(r,"contextmenu",this._clickListener,i)]),this._platform.IOS&&!this._cursorStyleIsSet&&(this._cursorOriginalValue=r.style.cursor,r.style.cursor="pointer",this._cursorStyleIsSet=!0),this._isAttached=!0}}detach(){this._isAttached&&(this._cleanups?.forEach(e=>e()),this._cleanups=void 0,this._platform.IOS&&this._cursorStyleIsSet&&(this._document.body.style.cursor=this._cursorOriginalValue,this._cursorStyleIsSet=!1),this._isAttached=!1)}_pointerDownListener=e=>{this._pointerDownEventTarget=Mt(e)};_clickListener=e=>{let r=Mt(e),i=e.type==="click"&&this._pointerDownEventTarget?this._pointerDownEventTarget:r;this._pointerDownEventTarget=null;let o=this._attachedOverlays.slice();for(let a=o.length-1;a>-1;a--){let s=o[a],l=s._outsidePointerEvents;if(!(!s.hasAttached()||!this.canReceiveEvent(s,e,l))){if(iD(s.overlayElement,r)||iD(s.overlayElement,i))break;this._ngZone?this._ngZone.run(()=>l.next(e)):l.next(e)}}};static \u0275fac=function(r){return new(r||t)};static \u0275prov=M({token:t,factory:t.\u0275fac})}return t})();function iD(t,n){let e=typeof ShadowRoot<"u"&&ShadowRoot,r=n;for(;r;){if(r===t)return!0;r=e&&r instanceof ShadowRoot?r.host:r.parentNode}return!1}var gD=(()=>{class t{static \u0275fac=function(r){return new(r||t)};static \u0275cmp=k({type:t,selectors:[["ng-component"]],hostAttrs:["cdk-overlay-style-loader",""],decls:0,vars:0,template:function(r,i){},styles:[`.cdk-overlay-container, .cdk-global-overlay-wrapper {
  pointer-events: none;
  top: 0;
  left: 0;
  height: 100%;
  width: 100%;
}

.cdk-overlay-container {
  position: fixed;
}
@layer cdk-overlay {
  .cdk-overlay-container {
    z-index: 1000;
  }
}
.cdk-overlay-container:empty {
  display: none;
}

.cdk-global-overlay-wrapper {
  display: flex;
  position: absolute;
}
@layer cdk-overlay {
  .cdk-global-overlay-wrapper {
    z-index: 1000;
  }
}

.cdk-overlay-pane {
  position: absolute;
  pointer-events: auto;
  box-sizing: border-box;
  display: flex;
  max-width: 100%;
  max-height: 100%;
}
@layer cdk-overlay {
  .cdk-overlay-pane {
    z-index: 1000;
  }
}

.cdk-overlay-backdrop {
  position: absolute;
  top: 0;
  bottom: 0;
  left: 0;
  right: 0;
  pointer-events: auto;
  -webkit-tap-highlight-color: transparent;
  opacity: 0;
  touch-action: manipulation;
}
@layer cdk-overlay {
  .cdk-overlay-backdrop {
    z-index: 1000;
    transition: opacity 400ms cubic-bezier(0.25, 0.8, 0.25, 1);
  }
}
@media (prefers-reduced-motion) {
  .cdk-overlay-backdrop {
    transition-duration: 1ms;
  }
}

.cdk-overlay-backdrop-showing {
  opacity: 1;
}
@media (forced-colors: active) {
  .cdk-overlay-backdrop-showing {
    opacity: 0.6;
  }
}

@layer cdk-overlay {
  .cdk-overlay-dark-backdrop {
    background: rgba(0, 0, 0, 0.32);
  }
}

.cdk-overlay-transparent-backdrop {
  transition: visibility 1ms linear, opacity 1ms linear;
  visibility: hidden;
  opacity: 1;
}
.cdk-overlay-transparent-backdrop.cdk-overlay-backdrop-showing, .cdk-high-contrast-active .cdk-overlay-transparent-backdrop {
  opacity: 0;
  visibility: visible;
}

.cdk-overlay-backdrop-noop-animation {
  transition: none;
}

.cdk-overlay-connected-position-bounding-box {
  position: absolute;
  display: flex;
  flex-direction: column;
  min-width: 1px;
  min-height: 1px;
}
@layer cdk-overlay {
  .cdk-overlay-connected-position-bounding-box {
    z-index: 1000;
  }
}

.cdk-global-scrollblock {
  position: fixed;
  width: 100%;
  overflow-y: scroll;
}

.cdk-overlay-popover {
  background: none;
  border: none;
  padding: 0;
  outline: 0;
  overflow: visible;
  position: fixed;
  pointer-events: none;
  white-space: normal;
  color: inherit;
  text-decoration: none;
  width: 100%;
  height: 100%;
  inset: auto;
  top: 0;
  left: 0;
}
.cdk-overlay-popover::backdrop {
  display: none;
}
.cdk-overlay-popover .cdk-overlay-backdrop {
  position: fixed;
  z-index: auto;
}
`],encapsulation:2})}return t})(),bD=(()=>{class t{_platform=f(Ae);_containerElement;_document=f(K);_styleLoader=f(yt);ngOnDestroy(){this._containerElement?.remove()}getContainerElement(){return this._loadStyles(),this._containerElement||this._createContainer(),this._containerElement}_createContainer(){let e="cdk-overlay-container";if(this._platform.isBrowser||Tb()){let i=this._document.querySelectorAll(`.${e}[platform="server"], .${e}[platform="test"]`);for(let o=0;o<i.length;o++)i[o].remove()}let r=this._document.createElement("div");r.classList.add(e),Tb()?r.setAttribute("platform","test"):this._platform.isBrowser||r.setAttribute("platform","server"),this._document.body.appendChild(r),this._containerElement=r}_loadStyles(){this._styleLoader.load(gD)}static \u0275fac=function(r){return new(r||t)};static \u0275prov=M({token:t,factory:t.\u0275fac})}return t})(),Sv=class{_renderer;_ngZone;element;_cleanupClick;_cleanupTransitionEnd;_fallbackTimeout;constructor(n,e,r,i){this._renderer=e,this._ngZone=r,this.element=n.createElement("div"),this.element.classList.add("cdk-overlay-backdrop"),this._cleanupClick=e.listen(this.element,"click",i)}detach(){this._ngZone.runOutsideAngular(()=>{let n=this.element;clearTimeout(this._fallbackTimeout),this._cleanupTransitionEnd?.(),this._cleanupTransitionEnd=this._renderer.listen(n,"transitionend",this.dispose),this._fallbackTimeout=setTimeout(this.dispose,500),n.style.pointerEvents="none",n.classList.remove("cdk-overlay-backdrop-showing")})}dispose=()=>{clearTimeout(this._fallbackTimeout),this._cleanupClick?.(),this._cleanupTransitionEnd?.(),this._cleanupClick=this._cleanupTransitionEnd=this._fallbackTimeout=void 0,this.element.remove()}};function Ev(t){return t&&t.nodeType===1}var Cv=Z([]),Kf=class{_portalOutlet;_host;_pane;_config;_ngZone;_keyboardDispatcher;_document;_location;_outsideClickDispatcher;_animationsDisabled;_injector;_renderer;_backdropClick=new D;_attachments=new D;_detachments=new D;_positionStrategy;_scrollStrategy;_locationChanges;_backdropRef=null;_detachContentMutationObserver;_detachContentAfterRenderRef;_disposed=!1;_previousHostParent;_keydownEvents=new D;_outsidePointerEvents=new D;_afterNextRenderRef;constructor(n,e,r,i,o,a,s,l,c,d=!1,u,p){this._portalOutlet=n,this._host=e,this._pane=r,this._config=i,this._ngZone=o,this._keyboardDispatcher=a,this._document=s,this._location=l,this._outsideClickDispatcher=c,this._animationsDisabled=d,this._injector=u,this._renderer=p,i.scrollStrategy&&(this._scrollStrategy=i.scrollStrategy,this._scrollStrategy.attach(this)),this._positionStrategy=i.positionStrategy}get overlayElement(){return this._pane}get backdropElement(){return this._backdropRef?.element||null}get hostElement(){return this._host}get eventPredicate(){return this._config?.eventPredicate||null}attach(n){if(this._disposed)return null;this._attachHost();let e=this._portalOutlet.attach(n);if(this._positionStrategy?.attach(this),this._updateStackingOrder(),this._updateElementSize(),this._updateElementDirection(),te(()=>{Cv.update(r=>r.includes(this)?r:[...r,this])}),this._scrollStrategy&&this._scrollStrategy.enable(),this._afterNextRenderRef?.destroy(),this._afterNextRenderRef=Nr(()=>{this.hasAttached()&&this.updatePosition()},{injector:this._injector}),this._togglePointerEvents(!0),this._config.hasBackdrop&&this._attachBackdrop(),this._config.panelClass&&this._toggleClasses(this._pane,this._config.panelClass,!0),this._attachments.next(),this._completeDetachContent(),this._keyboardDispatcher.add(this),this._config.disposeOnNavigation===!0||this._config.disposeOnNavigation==="pop-state"){let r=this._location.subscribe(()=>this.dispose());this._locationChanges=()=>r.unsubscribe()}else this._config.disposeOnNavigation==="url-change"&&(this._locationChanges=this._location.onUrlChange(()=>this.dispose()));return this._outsideClickDispatcher.add(this),typeof e?.onDestroy=="function"&&e.onDestroy(()=>{this.hasAttached()&&this._ngZone.runOutsideAngular(()=>Promise.resolve().then(()=>this.detach()))}),e}detach(){if(!this.hasAttached())return;this.detachBackdrop(),this._togglePointerEvents(!1),this._positionStrategy&&this._positionStrategy.detach&&this._positionStrategy.detach(),this._scrollStrategy&&this._scrollStrategy.disable();let n=this._portalOutlet.detach();return this._detachments.next(),this._completeDetachContent(),this._keyboardDispatcher.remove(this),this._detachContentWhenEmpty(),this._locationChanges?.(),this._outsideClickDispatcher.remove(this),te(()=>{Cv.update(e=>e.filter(r=>r!==this))}),n}dispose(){if(this._disposed)return;let n=this.hasAttached();this._positionStrategy&&this._positionStrategy.dispose(),this._disposeScrollStrategy(),this._backdropRef?.dispose(),this._locationChanges?.(),this._keyboardDispatcher.remove(this),this._portalOutlet.dispose(),this._attachments.complete(),this._backdropClick.complete(),this._keydownEvents.complete(),this._outsidePointerEvents.complete(),this._outsideClickDispatcher.remove(this),this._host?.remove(),this._afterNextRenderRef?.destroy(),this._previousHostParent=this._pane=this._host=this._backdropRef=null,n&&this._detachments.next(),this._detachments.complete(),this._completeDetachContent(),this._disposed=!0,te(()=>{Cv.update(e=>e.filter(r=>r!==this))})}hasAttached(){return this._portalOutlet.hasAttached()}backdropClick(){return this._backdropClick}attachments(){return this._attachments}detachments(){return this._detachments}keydownEvents(){return this._keydownEvents}outsidePointerEvents(){return this._outsidePointerEvents}getConfig(){return this._config}updatePosition(){this._positionStrategy&&this._positionStrategy.apply()}updatePositionStrategy(n){n!==this._positionStrategy&&(this._positionStrategy&&this._positionStrategy.dispose(),this._positionStrategy=n,this.hasAttached()&&(n.attach(this),this.updatePosition()))}updateSize(n){this._config=y(y({},this._config),n),this._updateElementSize()}setDirection(n){this._config=X(y({},this._config),{direction:n}),this._updateElementDirection()}addPanelClass(n){this._pane&&this._toggleClasses(this._pane,n,!0)}removePanelClass(n){this._pane&&this._toggleClasses(this._pane,n,!1)}getDirection(){let n=this._config.direction;return n?typeof n=="string"?n:n.value:"ltr"}updateScrollStrategy(n){n!==this._scrollStrategy&&(this._disposeScrollStrategy(),this._scrollStrategy=n,this.hasAttached()&&(n.attach(this),n.enable()))}_updateElementDirection(){this._host.setAttribute("dir",this.getDirection())}_updateElementSize(){if(!this._pane)return;let n=this._pane.style;n.width=ot(this._config.width),n.height=ot(this._config.height),n.minWidth=ot(this._config.minWidth),n.minHeight=ot(this._config.minHeight),n.maxWidth=ot(this._config.maxWidth),n.maxHeight=ot(this._config.maxHeight)}_togglePointerEvents(n){this._pane.style.pointerEvents=n?"":"none"}_attachHost(){if(!this._host.parentElement){let n=this._config.usePopover?this._positionStrategy?.getPopoverInsertionPoint?.():null;Ev(n)?n.after(this._host):n?.type==="parent"?n.element.appendChild(this._host):this._previousHostParent?.appendChild(this._host)}if(this._config.usePopover)try{this._host.showPopover()}catch{}}_attachBackdrop(){let n="cdk-overlay-backdrop-showing";this._backdropRef?.dispose(),this._backdropRef=new Sv(this._document,this._renderer,this._ngZone,e=>{this._backdropClick.next(e)}),this._animationsDisabled&&this._backdropRef.element.classList.add("cdk-overlay-backdrop-noop-animation"),this._config.backdropClass&&this._toggleClasses(this._backdropRef.element,this._config.backdropClass,!0),this._config.usePopover?this._host.prepend(this._backdropRef.element):this._host.parentElement.insertBefore(this._backdropRef.element,this._host),!this._animationsDisabled&&typeof requestAnimationFrame<"u"?this._ngZone.runOutsideAngular(()=>{requestAnimationFrame(()=>this._backdropRef?.element.classList.add(n))}):this._backdropRef.element.classList.add(n)}_updateStackingOrder(){!this._config.usePopover&&this._host.nextSibling&&this._host.parentNode.appendChild(this._host)}detachBackdrop(){this._animationsDisabled?(this._backdropRef?.dispose(),this._backdropRef=null):this._backdropRef?.detach()}_toggleClasses(n,e,r){let i=Db(e||[]).filter(o=>!!o);i.length&&(r?n.classList.add(...i):n.classList.remove(...i))}_detachContentWhenEmpty(){let n=!1;try{this._detachContentAfterRenderRef=Nr(()=>{n=!0,this._detachContent()},{injector:this._injector})}catch(e){if(n)throw e;this._detachContent()}globalThis.MutationObserver&&this._pane&&(this._detachContentMutationObserver||=new globalThis.MutationObserver(()=>{this._detachContent()}),this._detachContentMutationObserver.observe(this._pane,{childList:!0}))}_detachContent(){(!this._pane||!this._host||this._pane.children.length===0)&&(this._pane&&this._config.panelClass&&this._toggleClasses(this._pane,this._config.panelClass,!1),this._host&&this._host.parentElement&&(this._previousHostParent=this._host.parentElement,this._host.remove()),this._completeDetachContent())}_completeDetachContent(){this._detachContentAfterRenderRef?.destroy(),this._detachContentAfterRenderRef=void 0,this._detachContentMutationObserver?.disconnect()}_disposeScrollStrategy(){let n=this._scrollStrategy;n?.disable(),n?.detach?.()}},oD="cdk-overlay-connected-position-bounding-box",HP=/([A-Za-z%]+)$/;function Dv(t,n){return new Zf(n,t.get(wo),t.get(K),t.get(Ae),t.get(bD))}var Zf=class{_viewportRuler;_document;_platform;_overlayContainer;_overlayRef;_isInitialRender=!1;_lastBoundingBoxSize={width:0,height:0};_isPushed=!1;_canPush=!0;_growAfterOpen=!1;_hasFlexibleDimensions=!0;_positionLocked=!1;_originRect;_overlayRect;_viewportRect;_containerRect;_viewportMargin=0;_scrollables=[];_preferredPositions=[];_origin;_pane;_isDisposed=!1;_boundingBox=null;_lastPosition=null;_lastScrollVisibility=null;_positionChanges=new D;_resizeSubscription=be.EMPTY;_offsetX=0;_offsetY=0;_transformOriginSelector;_appliedPanelClasses=[];_previousPushAmount=null;_popoverLocation="global";positionChanges=this._positionChanges;get positions(){return this._preferredPositions}constructor(n,e,r,i,o){this._viewportRuler=e,this._document=r,this._platform=i,this._overlayContainer=o,this.setOrigin(n)}attach(n){this._overlayRef&&this._overlayRef,this._validatePositions(),n.hostElement.classList.add(oD),this._overlayRef=n,this._boundingBox=n.hostElement,this._pane=n.overlayElement,this._isDisposed=!1,this._isInitialRender=!0,this._lastPosition=null,this._resizeSubscription.unsubscribe(),this._resizeSubscription=this._viewportRuler.change().subscribe(()=>{this._isInitialRender=!0,this.apply()})}apply(){if(this._isDisposed||!this._platform.isBrowser)return;if(!this._isInitialRender&&this._positionLocked&&this._lastPosition){this.reapplyLastPosition();return}this._clearPanelClasses(),this._resetOverlayElementStyles(),this._resetBoundingBoxStyles(),this._viewportRect=this._getNarrowedViewportRect(),this._originRect=this._getOriginRect(),this._overlayRect=this._pane.getBoundingClientRect(),this._containerRect=this._getContainerRect();let n=this._originRect,e=this._overlayRect,r=this._viewportRect,i=this._containerRect,o=[],a;for(let s of this._preferredPositions){let l=this._getOriginPoint(n,i,s),c=this._getOverlayPoint(l,e,s),d=this._getOverlayFit(c,e,r,s);if(d.isCompletelyWithinViewport){this._isPushed=!1,this._applyPosition(s,l);return}if(this._canFitWithFlexibleDimensions(d,c,r)){o.push({position:s,origin:l,overlayRect:e,boundingBoxRect:this._calculateBoundingBoxRect(l,s)});continue}(!a||a.overlayFit.visibleArea<d.visibleArea)&&(a={overlayFit:d,overlayPoint:c,originPoint:l,position:s,overlayRect:e})}if(o.length){let s=null,l=-1;for(let c of o){let d=c.boundingBoxRect.width*c.boundingBoxRect.height*(c.position.weight||1);d>l&&(l=d,s=c)}this._isPushed=!1,this._applyPosition(s.position,s.origin);return}if(this._canPush){this._isPushed=!0,this._applyPosition(a.position,a.originPoint);return}this._applyPosition(a.position,a.originPoint)}detach(){this._clearPanelClasses(),this._lastPosition=null,this._previousPushAmount=null,this._resizeSubscription.unsubscribe()}dispose(){this._isDisposed||(this._boundingBox&&So(this._boundingBox.style,{top:"",left:"",right:"",bottom:"",height:"",width:"",alignItems:"",justifyContent:""}),this._pane&&this._resetOverlayElementStyles(),this._overlayRef&&this._overlayRef.hostElement.classList.remove(oD),this.detach(),this._positionChanges.complete(),this._overlayRef=this._boundingBox=null,this._isDisposed=!0)}reapplyLastPosition(){if(this._isDisposed||!this._platform.isBrowser)return;let n=this._lastPosition;n?(this._originRect=this._getOriginRect(),this._overlayRect=this._pane.getBoundingClientRect(),this._viewportRect=this._getNarrowedViewportRect(),this._containerRect=this._getContainerRect(),this._applyPosition(n,this._getOriginPoint(this._originRect,this._containerRect,n))):this.apply()}withScrollableContainers(n){return this._scrollables=n,this}withPositions(n){return this._preferredPositions=n,n.indexOf(this._lastPosition)===-1&&(this._lastPosition=null),this._validatePositions(),this}withViewportMargin(n){return this._viewportMargin=n,this}withFlexibleDimensions(n=!0){return this._hasFlexibleDimensions=n,this}withGrowAfterOpen(n=!0){return this._growAfterOpen=n,this}withPush(n=!0){return this._canPush=n,this}withLockedPosition(n=!0){return this._positionLocked=n,this}setOrigin(n){return this._origin=n,this}withDefaultOffsetX(n){return this._offsetX=n,this}withDefaultOffsetY(n){return this._offsetY=n,this}withTransformOriginOn(n){return this._transformOriginSelector=n,this}withPopoverLocation(n){return this._popoverLocation=n,this}getPopoverInsertionPoint(){return this._popoverLocation==="global"?null:this._popoverLocation!=="inline"?this._popoverLocation:this._origin instanceof V?this._origin.nativeElement:Ev(this._origin)?this._origin:null}_getOriginPoint(n,e,r){let i;if(r.originX=="center")i=n.left+n.width/2;else{let a=this._isRtl()?n.right:n.left,s=this._isRtl()?n.left:n.right;i=r.originX=="start"?a:s}e.left<0&&(i-=e.left);let o;return r.originY=="center"?o=n.top+n.height/2:o=r.originY=="top"?n.top:n.bottom,e.top<0&&(o-=e.top),{x:i,y:o}}_getOverlayPoint(n,e,r){let i;r.overlayX=="center"?i=-e.width/2:r.overlayX==="start"?i=this._isRtl()?-e.width:0:i=this._isRtl()?0:-e.width;let o;return r.overlayY=="center"?o=-e.height/2:o=r.overlayY=="top"?0:-e.height,{x:n.x+i,y:n.y+o}}_getOverlayFit(n,e,r,i){let o=sD(e),{x:a,y:s}=n,l=this._getOffset(i,"x"),c=this._getOffset(i,"y");l&&(a+=l),c&&(s+=c);let d=0-a,u=a+o.width-r.width,p=0-s,m=s+o.height-r.height,g=this._subtractOverflows(o.width,d,u),C=this._subtractOverflows(o.height,p,m),E=g*C;return{visibleArea:E,isCompletelyWithinViewport:o.width*o.height===E,fitsInViewportVertically:C===o.height,fitsInViewportHorizontally:g==o.width}}_canFitWithFlexibleDimensions(n,e,r){if(this._hasFlexibleDimensions){let i=r.bottom-e.y,o=r.right-e.x,a=aD(this._overlayRef.getConfig().minHeight),s=aD(this._overlayRef.getConfig().minWidth),l=n.fitsInViewportVertically||a!=null&&a<=i,c=n.fitsInViewportHorizontally||s!=null&&s<=o;return l&&c}return!1}_pushOverlayOnScreen(n,e,r){if(this._previousPushAmount&&this._positionLocked)return{x:n.x+this._previousPushAmount.x,y:n.y+this._previousPushAmount.y};let i=sD(e),o=this._viewportRect,a=Math.max(n.x+i.width-o.width,0),s=Math.max(n.y+i.height-o.height,0),l=Math.max(o.top-r.top-n.y,0),c=Math.max(o.left-r.left-n.x,0),d=0,u=0;return i.width<=o.width?d=c||-a:d=n.x<this._getViewportMarginStart()?o.left-r.left-n.x:0,i.height<=o.height?u=l||-s:u=n.y<this._getViewportMarginTop()?o.top-r.top-n.y:0,this._previousPushAmount={x:d,y:u},{x:n.x+d,y:n.y+u}}_applyPosition(n,e){if(this._setTransformOrigin(n),this._setOverlayElementStyles(e,n),this._setBoundingBoxStyles(e,n),n.panelClass&&this._addPanelClasses(n.panelClass),this._positionChanges.observers.length){let r=this._getScrollVisibility();if(n!==this._lastPosition||!this._lastScrollVisibility||!zP(this._lastScrollVisibility,r)){let i=new Yf(n,r);this._positionChanges.next(i)}this._lastScrollVisibility=r}this._lastPosition=n,this._isInitialRender=!1}_setTransformOrigin(n){if(!this._transformOriginSelector)return;let e=this._boundingBox.querySelectorAll(this._transformOriginSelector),r,i=n.overlayY;n.overlayX==="center"?r="center":this._isRtl()?r=n.overlayX==="start"?"right":"left":r=n.overlayX==="start"?"left":"right";for(let o=0;o<e.length;o++)e[o].style.transformOrigin=`${r} ${i}`}_calculateBoundingBoxRect(n,e){let r=this._viewportRect,i=this._isRtl(),o,a,s;if(e.overlayY==="top")a=n.y,o=r.height-a+this._getViewportMarginBottom();else if(e.overlayY==="bottom")s=r.height-n.y+this._getViewportMarginTop()+this._getViewportMarginBottom(),o=r.height-s+this._getViewportMarginTop();else{let m=Math.min(r.bottom-n.y+r.top,n.y),g=this._lastBoundingBoxSize.height;o=m*2,a=n.y-m,o>g&&!this._isInitialRender&&!this._growAfterOpen&&(a=n.y-g/2)}let l=e.overlayX==="start"&&!i||e.overlayX==="end"&&i,c=e.overlayX==="end"&&!i||e.overlayX==="start"&&i,d,u,p;if(c)p=r.width-n.x+this._getViewportMarginStart()+this._getViewportMarginEnd(),d=n.x-this._getViewportMarginStart();else if(l)u=n.x,d=r.right-n.x-this._getViewportMarginEnd();else{let m=Math.min(r.right-n.x+r.left,n.x),g=this._lastBoundingBoxSize.width;d=m*2,u=n.x-m,d>g&&!this._isInitialRender&&!this._growAfterOpen&&(u=n.x-g/2)}return{top:a,left:u,bottom:s,right:p,width:d,height:o}}_setBoundingBoxStyles(n,e){let r=this._calculateBoundingBoxRect(n,e);!this._isInitialRender&&!this._growAfterOpen&&(r.height=Math.min(r.height,this._lastBoundingBoxSize.height),r.width=Math.min(r.width,this._lastBoundingBoxSize.width));let i={};if(this._hasExactPosition())i.top=i.left="0",i.bottom=i.right="auto",i.maxHeight=i.maxWidth="",i.width=i.height="100%";else{let o=this._overlayRef.getConfig().maxHeight,a=this._overlayRef.getConfig().maxWidth;i.width=ot(r.width),i.height=ot(r.height),i.top=ot(r.top)||"auto",i.bottom=ot(r.bottom)||"auto",i.left=ot(r.left)||"auto",i.right=ot(r.right)||"auto",e.overlayX==="center"?i.alignItems="center":i.alignItems=e.overlayX==="end"?"flex-end":"flex-start",e.overlayY==="center"?i.justifyContent="center":i.justifyContent=e.overlayY==="bottom"?"flex-end":"flex-start",o&&(i.maxHeight=ot(o)),a&&(i.maxWidth=ot(a))}this._lastBoundingBoxSize=r,So(this._boundingBox.style,i)}_resetBoundingBoxStyles(){So(this._boundingBox.style,{top:"0",left:"0",right:"0",bottom:"0",height:"",width:"",alignItems:"",justifyContent:""})}_resetOverlayElementStyles(){So(this._pane.style,{top:"",left:"",bottom:"",right:"",position:"",transform:""})}_setOverlayElementStyles(n,e){let r={},i=this._hasExactPosition(),o=this._hasFlexibleDimensions,a=this._overlayRef.getConfig();if(i){let d=this._viewportRuler.getViewportScrollPosition();So(r,this._getExactOverlayY(e,n,d)),So(r,this._getExactOverlayX(e,n,d))}else r.position="static";let s="",l=this._getOffset(e,"x"),c=this._getOffset(e,"y");l&&(s+=`translateX(${l}px) `),c&&(s+=`translateY(${c}px)`),r.transform=s.trim(),a.maxHeight&&(i?r.maxHeight=ot(a.maxHeight):o&&(r.maxHeight="")),a.maxWidth&&(i?r.maxWidth=ot(a.maxWidth):o&&(r.maxWidth="")),So(this._pane.style,r)}_getExactOverlayY(n,e,r){let i={top:"",bottom:""},o=this._getOverlayPoint(e,this._overlayRect,n);if(this._isPushed&&(o=this._pushOverlayOnScreen(o,this._overlayRect,r)),n.overlayY==="bottom"){let a=this._document.documentElement.clientHeight;i.bottom=`${a-(o.y+this._overlayRect.height)}px`}else i.top=ot(o.y);return i}_getExactOverlayX(n,e,r){let i={left:"",right:""},o=this._getOverlayPoint(e,this._overlayRect,n);this._isPushed&&(o=this._pushOverlayOnScreen(o,this._overlayRect,r));let a;if(this._isRtl()?a=n.overlayX==="end"?"left":"right":a=n.overlayX==="end"?"right":"left",a==="right"){let s=this._document.documentElement.clientWidth;i.right=`${s-(o.x+this._overlayRect.width)}px`}else i.left=ot(o.x);return i}_getScrollVisibility(){let n=this._getOriginRect(),e=this._pane.getBoundingClientRect(),r=this._scrollables.map(i=>i.getElementRef().nativeElement.getBoundingClientRect());return{isOriginClipped:rD(n,r),isOriginOutsideView:wv(n,r),isOverlayClipped:rD(e,r),isOverlayOutsideView:wv(e,r)}}_subtractOverflows(n,...e){return e.reduce((r,i)=>r-Math.max(i,0),n)}_getNarrowedViewportRect(){let n=this._document.documentElement.clientWidth,e=this._document.documentElement.clientHeight,r=this._viewportRuler.getViewportScrollPosition();return{top:r.top+this._getViewportMarginTop(),left:r.left+this._getViewportMarginStart(),right:r.left+n-this._getViewportMarginEnd(),bottom:r.top+e-this._getViewportMarginBottom(),width:n-this._getViewportMarginStart()-this._getViewportMarginEnd(),height:e-this._getViewportMarginTop()-this._getViewportMarginBottom()}}_isRtl(){return this._overlayRef.getDirection()==="rtl"}_hasExactPosition(){return!this._hasFlexibleDimensions||this._isPushed}_getOffset(n,e){return e==="x"?n.offsetX==null?this._offsetX:n.offsetX:n.offsetY==null?this._offsetY:n.offsetY}_validatePositions(){}_addPanelClasses(n){this._pane&&Db(n).forEach(e=>{e!==""&&this._appliedPanelClasses.indexOf(e)===-1&&(this._appliedPanelClasses.push(e),this._pane.classList.add(e))})}_clearPanelClasses(){this._pane&&(this._appliedPanelClasses.forEach(n=>{this._pane.classList.remove(n)}),this._appliedPanelClasses=[])}_getViewportMarginStart(){return typeof this._viewportMargin=="number"?this._viewportMargin:this._viewportMargin?.start??0}_getViewportMarginEnd(){return typeof this._viewportMargin=="number"?this._viewportMargin:this._viewportMargin?.end??0}_getViewportMarginTop(){return typeof this._viewportMargin=="number"?this._viewportMargin:this._viewportMargin?.top??0}_getViewportMarginBottom(){return typeof this._viewportMargin=="number"?this._viewportMargin:this._viewportMargin?.bottom??0}_getOriginRect(){let n=this._origin;if(n instanceof V)return n.nativeElement.getBoundingClientRect();if(n instanceof Element)return n.getBoundingClientRect();let e=n.width||0,r=n.height||0;return{top:n.y,bottom:n.y+r,left:n.x,right:n.x+e,height:r,width:e}}_getContainerRect(){let n=this._overlayRef.getConfig().usePopover&&this._popoverLocation!=="global",e=this._overlayContainer.getContainerElement();n&&(e.style.display="block");let r=e.getBoundingClientRect();return n&&(e.style.display=""),r}};function So(t,n){for(let e in n)Object.hasOwn(n,e)&&(t[e]=n[e]);return t}function aD(t){if(typeof t!="number"&&t!=null){let[n,e]=t.split(HP);return!e||e==="px"?parseFloat(n):null}return t||null}function sD(t){return{top:Math.floor(t.top),right:Math.floor(t.right),bottom:Math.floor(t.bottom),left:Math.floor(t.left),width:Math.floor(t.width),height:Math.floor(t.height)}}function zP(t,n){return t===n?!0:t.isOriginClipped===n.isOriginClipped&&t.isOriginOutsideView===n.isOriginOutsideView&&t.isOverlayClipped===n.isOverlayClipped&&t.isOverlayOutsideView===n.isOverlayOutsideView}var lD="cdk-global-overlay-wrapper";function vD(t){return new Xf}var Xf=class{_overlayRef;_cssPosition="static";_topOffset="";_bottomOffset="";_alignItems="";_xPosition="";_xOffset="";_width="";_height="";_isDisposed=!1;attach(n){let e=n.getConfig();this._overlayRef=n,this._width&&!e.width&&n.updateSize({width:this._width}),this._height&&!e.height&&n.updateSize({height:this._height}),n.hostElement.classList.add(lD),this._isDisposed=!1}top(n=""){return this._bottomOffset="",this._topOffset=n,this._alignItems="flex-start",this}left(n=""){return this._xOffset=n,this._xPosition="left",this}bottom(n=""){return this._topOffset="",this._bottomOffset=n,this._alignItems="flex-end",this}right(n=""){return this._xOffset=n,this._xPosition="right",this}start(n=""){return this._xOffset=n,this._xPosition="start",this}end(n=""){return this._xOffset=n,this._xPosition="end",this}width(n=""){return this._overlayRef?this._overlayRef.updateSize({width:n}):this._width=n,this}height(n=""){return this._overlayRef?this._overlayRef.updateSize({height:n}):this._height=n,this}centerHorizontally(n=""){return this.left(n),this._xPosition="center",this}centerVertically(n=""){return this.top(n),this._alignItems="center",this}apply(){if(!this._overlayRef||!this._overlayRef.hasAttached())return;let n=this._overlayRef.overlayElement.style,e=this._overlayRef.hostElement.style,r=this._overlayRef.getConfig(),{width:i,height:o,maxWidth:a,maxHeight:s}=r,l=(i==="100%"||i==="100vw")&&(!a||a==="100%"||a==="100vw"),c=(o==="100%"||o==="100vh")&&(!s||s==="100%"||s==="100vh"),d=this._xPosition,u=this._xOffset,p=this._overlayRef.getConfig().direction==="rtl",m="",g="",C="";l?C="flex-start":d==="center"?(C="center",p?g=u:m=u):p?d==="left"||d==="end"?(C="flex-end",m=u):(d==="right"||d==="start")&&(C="flex-start",g=u):d==="left"||d==="start"?(C="flex-start",m=u):(d==="right"||d==="end")&&(C="flex-end",g=u),n.position=this._cssPosition,n.marginLeft=l?"0":m,n.marginTop=c?"0":this._topOffset,n.marginBottom=this._bottomOffset,n.marginRight=l?"0":g,e.justifyContent=C,e.alignItems=c?"flex-start":this._alignItems}dispose(){if(this._isDisposed||!this._overlayRef)return;let n=this._overlayRef.overlayElement.style,e=this._overlayRef.hostElement,r=e.style;e.classList.remove(lD),r.justifyContent=r.alignItems=n.marginTop=n.marginBottom=n.marginLeft=n.marginRight=n.position="",this._overlayRef=null,this._isDisposed=!0}},yD=(()=>{class t{_injector=f(pe);global(){return vD()}flexibleConnectedTo(e){return Dv(this._injector,e)}static \u0275fac=function(r){return new(r||t)};static \u0275prov=M({token:t,factory:t.\u0275fac})}return t})(),oc=new v("OVERLAY_DEFAULT_CONFIG");function Iv(t,n){t.get(yt).load(gD);let e=t.get(bD),r=t.get(K),i=t.get(tt),o=t.get(dn),a=t.get(kn),s=t.get(Te,null,{optional:!0})||t.get(st).createRenderer(null,null),l=new rc(n),c=t.get(oc,null,{optional:!0})?.usePopover??!0;l.direction=l.direction||a.value,!r.body||!("showPopover"in r.body)?l.usePopover=!1:l.usePopover=n?.usePopover??c;let d=r.createElement("div"),u=r.createElement("div");d.id=i.getId("cdk-overlay-"),d.classList.add("cdk-overlay-pane"),u.appendChild(d),l.usePopover&&(u.setAttribute("popover","manual"),u.classList.add("cdk-overlay-popover"));let p=l.usePopover?l.positionStrategy?.getPopoverInsertionPoint?.():null;return Ev(p)?p.after(u):p?.type==="parent"?p.element.appendChild(u):e.getContainerElement().appendChild(u),new Kf(new Hf(d,o,t),u,d,l,t.get(A),t.get(pD),r,t.get(ai),t.get(hD),n?.disableAnimations??t.get(_s,null,{optional:!0})==="NoopAnimations",t.get(Re),s)}var _D=(()=>{class t{scrollStrategies=f(fD);_positionBuilder=f(yD);_injector=f(pe);create(e){return Iv(this._injector,e)}position(){return this._positionBuilder}static \u0275fac=function(r){return new(r||t)};static \u0275prov=M({token:t,factory:t.\u0275fac})}return t})(),$P=[{originX:"start",originY:"bottom",overlayX:"start",overlayY:"top"},{originX:"start",originY:"top",overlayX:"start",overlayY:"bottom"},{originX:"end",originY:"top",overlayX:"end",overlayY:"bottom"},{originX:"end",originY:"bottom",overlayX:"end",overlayY:"top"}],WP=new v("cdk-connected-overlay-scroll-strategy",{providedIn:"root",factory:()=>{let t=f(pe);return()=>ic(t)}}),Ha=(()=>{class t{elementRef=f(V);static \u0275fac=function(r){return new(r||t)};static \u0275dir=I({type:t,selectors:[["","cdk-overlay-origin",""],["","overlay-origin",""],["","cdkOverlayOrigin",""]],exportAs:["cdkOverlayOrigin"]})}return t})(),xD=new v("cdk-connected-overlay-default-config"),Qf=(()=>{class t{_dir=f(kn,{optional:!0});_injector=f(pe);_overlayRef;_templatePortal;_backdropSubscription=be.EMPTY;_attachSubscription=be.EMPTY;_detachSubscription=be.EMPTY;_positionSubscription=be.EMPTY;_offsetX;_offsetY;_position;_scrollStrategyFactory=f(WP);_ngZone=f(A);origin;positions;positionStrategy;get offsetX(){return this._offsetX}set offsetX(e){this._offsetX=e,this._position&&this._updatePositionStrategy(this._position)}get offsetY(){return this._offsetY}set offsetY(e){this._offsetY=e,this._position&&this._updatePositionStrategy(this._position)}width;height;minWidth;minHeight;backdropClass;panelClass;viewportMargin=0;scrollStrategy;open=!1;disableClose=!1;transformOriginSelector;hasBackdrop=!1;lockPosition=!1;flexibleDimensions=!1;growAfterOpen=!1;push=!1;disposeOnNavigation=!1;usePopover;matchWidth=!1;set _config(e){typeof e!="string"&&this._assignConfig(e)}backdropClick=new F;positionChange=new F;attach=new F;detach=new F;overlayKeydown=new F;overlayOutsideClick=new F;constructor(){let e=f(sn),r=f(Ot),i=f(xD,{optional:!0}),o=f(oc,{optional:!0});this.usePopover=o?.usePopover===!1?null:"global",this._templatePortal=new Co(e,r),this.scrollStrategy=this._scrollStrategyFactory(),i&&this._assignConfig(i)}get overlayRef(){return this._overlayRef}get dir(){return this._dir?this._dir.value:"ltr"}ngOnDestroy(){this._attachSubscription.unsubscribe(),this._detachSubscription.unsubscribe(),this._backdropSubscription.unsubscribe(),this._positionSubscription.unsubscribe(),this._overlayRef?.dispose()}ngOnChanges(e){this._position&&(this._updatePositionStrategy(this._position),this._overlayRef?.updateSize({width:this._getWidth(),minWidth:this.minWidth,height:this.height,minHeight:this.minHeight}),e.origin&&this.open&&this._position.apply()),e.open&&(this.open?this.attachOverlay():this.detachOverlay())}_createOverlay(){(!this.positions||!this.positions.length)&&(this.positions=$P);let e=this._overlayRef=Iv(this._injector,this._buildConfig());this._attachSubscription=e.attachments().subscribe(()=>this.attach.emit()),this._detachSubscription=e.detachments().subscribe(()=>this.detach.emit()),e.keydownEvents().subscribe(r=>{this.overlayKeydown.next(r),r.keyCode===27&&!this.disableClose&&!Mn(r)&&(r.preventDefault(),this.detachOverlay())}),this._overlayRef.outsidePointerEvents().subscribe(r=>{let i=this._getOriginElement(),o=Mt(r);(!i||i!==o&&!i.contains(o))&&this.overlayOutsideClick.next(r)})}_buildConfig(){let e=this._position=this.positionStrategy||this._createPositionStrategy(),r=new rc({direction:this._dir||"ltr",positionStrategy:e,scrollStrategy:this.scrollStrategy,hasBackdrop:this.hasBackdrop,disposeOnNavigation:this.disposeOnNavigation,usePopover:!!this.usePopover});return(this.height||this.height===0)&&(r.height=this.height),(this.minWidth||this.minWidth===0)&&(r.minWidth=this.minWidth),(this.minHeight||this.minHeight===0)&&(r.minHeight=this.minHeight),this.backdropClass&&(r.backdropClass=this.backdropClass),this.panelClass&&(r.panelClass=this.panelClass),r}_updatePositionStrategy(e){let r=this.positions.map(i=>({originX:i.originX,originY:i.originY,overlayX:i.overlayX,overlayY:i.overlayY,offsetX:i.offsetX||this.offsetX,offsetY:i.offsetY||this.offsetY,panelClass:i.panelClass||void 0}));return e.setOrigin(this._getOrigin()).withPositions(r).withFlexibleDimensions(this.flexibleDimensions).withPush(this.push).withGrowAfterOpen(this.growAfterOpen).withViewportMargin(this.viewportMargin).withLockedPosition(this.lockPosition).withTransformOriginOn(this.transformOriginSelector).withPopoverLocation(this.usePopover===null?"global":this.usePopover)}_createPositionStrategy(){let e=Dv(this._injector,this._getOrigin());return this._updatePositionStrategy(e),e}_getOrigin(){return this.origin instanceof Ha?this.origin.elementRef:this.origin}_getOriginElement(){return this.origin instanceof Ha?this.origin.elementRef.nativeElement:this.origin instanceof V?this.origin.nativeElement:typeof Element<"u"&&this.origin instanceof Element?this.origin:null}_getWidth(){return this.width?this.width:this.matchWidth?this._getOriginElement()?.getBoundingClientRect?.().width:void 0}attachOverlay(){this._overlayRef||this._createOverlay();let e=this._overlayRef;e.getConfig().hasBackdrop=this.hasBackdrop,e.updateSize({width:this._getWidth()}),e.hasAttached()||e.attach(this._templatePortal),this.hasBackdrop?this._backdropSubscription=e.backdropClick().subscribe(r=>this.backdropClick.emit(r)):this._backdropSubscription.unsubscribe(),this._positionSubscription.unsubscribe(),this.positionChange.observers.length>0&&(this._positionSubscription=this._position.positionChanges.pipe(Mm(()=>this.positionChange.observers.length>0)).subscribe(r=>{this._ngZone.run(()=>this.positionChange.emit(r)),this.positionChange.observers.length===0&&this._positionSubscription.unsubscribe()})),this.open=!0}detachOverlay(){this._overlayRef?.detach(),this._backdropSubscription.unsubscribe(),this._positionSubscription.unsubscribe(),this.open=!1}_assignConfig(e){this.origin=e.origin??this.origin,this.positions=e.positions??this.positions,this.positionStrategy=e.positionStrategy??this.positionStrategy,this.offsetX=e.offsetX??this.offsetX,this.offsetY=e.offsetY??this.offsetY,this.width=e.width??this.width,this.height=e.height??this.height,this.minWidth=e.minWidth??this.minWidth,this.minHeight=e.minHeight??this.minHeight,this.backdropClass=e.backdropClass??this.backdropClass,this.panelClass=e.panelClass??this.panelClass,this.viewportMargin=e.viewportMargin??this.viewportMargin,this.scrollStrategy=e.scrollStrategy??this.scrollStrategy,this.disableClose=e.disableClose??this.disableClose,this.transformOriginSelector=e.transformOriginSelector??this.transformOriginSelector,this.hasBackdrop=e.hasBackdrop??this.hasBackdrop,this.lockPosition=e.lockPosition??this.lockPosition,this.flexibleDimensions=e.flexibleDimensions??this.flexibleDimensions,this.growAfterOpen=e.growAfterOpen??this.growAfterOpen,this.push=e.push??this.push,this.disposeOnNavigation=e.disposeOnNavigation??this.disposeOnNavigation,this.usePopover=e.usePopover??this.usePopover,this.matchWidth=e.matchWidth??this.matchWidth}static \u0275fac=function(r){return new(r||t)};static \u0275dir=I({type:t,selectors:[["","cdk-connected-overlay",""],["","connected-overlay",""],["","cdkConnectedOverlay",""]],inputs:{origin:[0,"cdkConnectedOverlayOrigin","origin"],positions:[0,"cdkConnectedOverlayPositions","positions"],positionStrategy:[0,"cdkConnectedOverlayPositionStrategy","positionStrategy"],offsetX:[0,"cdkConnectedOverlayOffsetX","offsetX"],offsetY:[0,"cdkConnectedOverlayOffsetY","offsetY"],width:[0,"cdkConnectedOverlayWidth","width"],height:[0,"cdkConnectedOverlayHeight","height"],minWidth:[0,"cdkConnectedOverlayMinWidth","minWidth"],minHeight:[0,"cdkConnectedOverlayMinHeight","minHeight"],backdropClass:[0,"cdkConnectedOverlayBackdropClass","backdropClass"],panelClass:[0,"cdkConnectedOverlayPanelClass","panelClass"],viewportMargin:[0,"cdkConnectedOverlayViewportMargin","viewportMargin"],scrollStrategy:[0,"cdkConnectedOverlayScrollStrategy","scrollStrategy"],open:[0,"cdkConnectedOverlayOpen","open"],disableClose:[0,"cdkConnectedOverlayDisableClose","disableClose"],transformOriginSelector:[0,"cdkConnectedOverlayTransformOriginOn","transformOriginSelector"],hasBackdrop:[2,"cdkConnectedOverlayHasBackdrop","hasBackdrop",T],lockPosition:[2,"cdkConnectedOverlayLockPosition","lockPosition",T],flexibleDimensions:[2,"cdkConnectedOverlayFlexibleDimensions","flexibleDimensions",T],growAfterOpen:[2,"cdkConnectedOverlayGrowAfterOpen","growAfterOpen",T],push:[2,"cdkConnectedOverlayPush","push",T],disposeOnNavigation:[2,"cdkConnectedOverlayDisposeOnNavigation","disposeOnNavigation",e=>e==="url-change"||e==="pop-state"?e:T(e)],usePopover:[0,"cdkConnectedOverlayUsePopover","usePopover"],matchWidth:[2,"cdkConnectedOverlayMatchWidth","matchWidth",T],_config:[0,"cdkConnectedOverlay","_config"]},outputs:{backdropClick:"backdropClick",positionChange:"positionChange",attach:"attach",detach:"detach",overlayKeydown:"overlayKeydown",overlayOutsideClick:"overlayOutsideClick"},exportAs:["cdkConnectedOverlay"],features:[Le]})}return t})(),Mv=(()=>{class t{static \u0275fac=function(r){return new(r||t)};static \u0275mod=j({type:t});static \u0275inj=L({providers:[_D],imports:[xe,zf,xv,xv]})}return t})();var CD=(()=>{class t{_animationsDisabled=_t();state="unchecked";disabled=!1;appearance="full";static \u0275fac=function(r){return new(r||t)};static \u0275cmp=k({type:t,selectors:[["mat-pseudo-checkbox"]],hostAttrs:[1,"mat-pseudo-checkbox"],hostVars:12,hostBindings:function(r,i){r&2&&ie("mat-pseudo-checkbox-indeterminate",i.state==="indeterminate")("mat-pseudo-checkbox-checked",i.state==="checked")("mat-pseudo-checkbox-disabled",i.disabled)("mat-pseudo-checkbox-minimal",i.appearance==="minimal")("mat-pseudo-checkbox-full",i.appearance==="full")("_mat-animation-noopable",i._animationsDisabled)},inputs:{state:"state",disabled:"disabled",appearance:"appearance"},decls:0,vars:0,template:function(r,i){},styles:[`.mat-pseudo-checkbox {
  border-radius: 2px;
  cursor: pointer;
  display: inline-block;
  vertical-align: middle;
  box-sizing: border-box;
  position: relative;
  flex-shrink: 0;
  transition: border-color 90ms cubic-bezier(0, 0, 0.2, 0.1), background-color 90ms cubic-bezier(0, 0, 0.2, 0.1);
}
.mat-pseudo-checkbox::after {
  position: absolute;
  opacity: 0;
  content: "";
  border-bottom: 2px solid currentColor;
  transition: opacity 90ms cubic-bezier(0, 0, 0.2, 0.1);
}
.mat-pseudo-checkbox._mat-animation-noopable {
  transition: none !important;
  animation: none !important;
}
.mat-pseudo-checkbox._mat-animation-noopable::after {
  transition: none;
}

.mat-pseudo-checkbox-disabled {
  cursor: default;
}

.mat-pseudo-checkbox-indeterminate::after {
  left: 1px;
  opacity: 1;
  border-radius: 2px;
}

.mat-pseudo-checkbox-checked::after {
  left: 1px;
  border-left: 2px solid currentColor;
  transform: rotate(-45deg);
  opacity: 1;
  box-sizing: content-box;
}

.mat-pseudo-checkbox-minimal.mat-pseudo-checkbox-checked::after, .mat-pseudo-checkbox-minimal.mat-pseudo-checkbox-indeterminate::after {
  color: var(--%NS%mat-pseudo-checkbox-minimal-selected-checkmark-color, var(--%NS%mat-sys-primary));
}
.mat-pseudo-checkbox-minimal.mat-pseudo-checkbox-checked.mat-pseudo-checkbox-disabled::after, .mat-pseudo-checkbox-minimal.mat-pseudo-checkbox-indeterminate.mat-pseudo-checkbox-disabled::after {
  color: var(--%NS%mat-pseudo-checkbox-minimal-disabled-selected-checkmark-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 38%, transparent));
}

.mat-pseudo-checkbox-full {
  border-color: var(--%NS%mat-pseudo-checkbox-full-unselected-icon-color, var(--%NS%mat-sys-on-surface-variant));
  border-width: 2px;
  border-style: solid;
}
.mat-pseudo-checkbox-full.mat-pseudo-checkbox-disabled {
  border-color: var(--%NS%mat-pseudo-checkbox-full-disabled-unselected-icon-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 38%, transparent));
}
.mat-pseudo-checkbox-full.mat-pseudo-checkbox-checked, .mat-pseudo-checkbox-full.mat-pseudo-checkbox-indeterminate {
  background-color: var(--%NS%mat-pseudo-checkbox-full-selected-icon-color, var(--%NS%mat-sys-primary));
  border-color: transparent;
}
.mat-pseudo-checkbox-full.mat-pseudo-checkbox-checked::after, .mat-pseudo-checkbox-full.mat-pseudo-checkbox-indeterminate::after {
  color: var(--%NS%mat-pseudo-checkbox-full-selected-checkmark-color, var(--%NS%mat-sys-on-primary));
}
.mat-pseudo-checkbox-full.mat-pseudo-checkbox-checked.mat-pseudo-checkbox-disabled, .mat-pseudo-checkbox-full.mat-pseudo-checkbox-indeterminate.mat-pseudo-checkbox-disabled {
  background-color: var(--%NS%mat-pseudo-checkbox-full-disabled-selected-icon-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 38%, transparent));
}
.mat-pseudo-checkbox-full.mat-pseudo-checkbox-checked.mat-pseudo-checkbox-disabled::after, .mat-pseudo-checkbox-full.mat-pseudo-checkbox-indeterminate.mat-pseudo-checkbox-disabled::after {
  color: var(--%NS%mat-pseudo-checkbox-full-disabled-selected-checkmark-color, var(--%NS%mat-sys-surface));
}

.mat-pseudo-checkbox {
  width: 18px;
  height: 18px;
}

.mat-pseudo-checkbox-minimal.mat-pseudo-checkbox-checked::after {
  width: 14px;
  height: 6px;
  transform-origin: center;
  top: -4.2426406871px;
  left: 0;
  bottom: 0;
  right: 0;
  margin: auto;
}
.mat-pseudo-checkbox-minimal.mat-pseudo-checkbox-indeterminate::after {
  top: 8px;
  width: 16px;
}

.mat-pseudo-checkbox-full.mat-pseudo-checkbox-checked::after {
  width: 10px;
  height: 4px;
  transform-origin: center;
  top: -2.8284271247px;
  left: 0;
  bottom: 0;
  right: 0;
  margin: auto;
}
.mat-pseudo-checkbox-full.mat-pseudo-checkbox-indeterminate::after {
  top: 6px;
  width: 12px;
}
`],encapsulation:2})}return t})();var Nv=new v("MAT_OPTION_PARENT_COMPONENT"),Tv=new v("MatOptgroup");var kv=class{source;isUserInput;constructor(n,e=!1){this.source=n,this.isUserInput=e}},za=(()=>{class t{_element=f(V);_changeDetectorRef=f(Ve);_parent=f(Nv,{optional:!0});group=f(Tv,{optional:!0});_signalDisableRipple=!1;_selected=!1;_active=!1;_mostRecentViewValue="";get multiple(){return this._parent&&this._parent.multiple}get selected(){return this._selected}value;id=f(tt).getId("mat-option-");get disabled(){return this.group&&this.group.disabled||this._disabled()}set disabled(e){this._disabled.set(e)}_disabled=Z(!1);get disableRipple(){return this._signalDisableRipple?this._parent.disableRipple():!!this._parent?.disableRipple}get hideSingleSelectionIndicator(){return!!(this._parent&&this._parent.hideSingleSelectionIndicator)}onSelectionChange=new F;_text;_stateChanges=new D;constructor(){let e=f(yt);e.load(or),e.load(Eb),this._signalDisableRipple=!!this._parent&&At(this._parent.disableRipple)}get active(){return this._active}get viewValue(){return(this._text?.nativeElement.textContent||"").trim()}select(e=!0){this._selected||(this._selected=!0,this._changeDetectorRef.markForCheck(),e&&this._emitSelectionChangeEvent())}deselect(e=!0){this._selected&&(this._selected=!1,this._changeDetectorRef.markForCheck(),e&&this._emitSelectionChangeEvent())}focus(e,r){let i=this._getHostElement();typeof i.focus=="function"&&i.focus(r)}setActiveStyles(){this._active||(this._active=!0,this._changeDetectorRef.markForCheck())}setInactiveStyles(){this._active&&(this._active=!1,this._changeDetectorRef.markForCheck())}getLabel(){return this.viewValue}_handleKeydown(e){(e.keyCode===13||e.keyCode===32)&&!Mn(e)&&(this._selectViaInteraction(),e.preventDefault())}_selectViaInteraction(){this.disabled||(this._selected=this.multiple?!this._selected:!0,this._changeDetectorRef.markForCheck(),this._emitSelectionChangeEvent(!0))}_getTabIndex(){return this.disabled?"-1":"0"}_getHostElement(){return this._element.nativeElement}ngAfterViewChecked(){if(this._selected){let e=this.viewValue;e!==this._mostRecentViewValue&&(this._mostRecentViewValue&&this._stateChanges.next(),this._mostRecentViewValue=e)}}ngOnDestroy(){this._stateChanges.complete()}_emitSelectionChangeEvent(e=!1){this.onSelectionChange.emit(new kv(this,e))}static \u0275fac=function(r){return new(r||t)};static \u0275cmp=(function(){let e=["text"],r=[[["mat-icon"]],"*"],i=["mat-icon","*"];function o(l,c){if(l&1&&ye(0,"mat-pseudo-checkbox",1),l&2){let d=z();he("disabled",d.disabled)("state",d.selected?"checked":"unchecked")}}function a(l,c){if(l&1&&ye(0,"mat-pseudo-checkbox",3),l&2){let d=z();he("disabled",d.disabled)}}function s(l,c){if(l&1&&(b(0,"span",4),x(1),h()),l&2){let d=z();_(),Kt("(",d.group.label,")")}}return k({type:t,selectors:[["mat-option"]],viewQuery:function(c,d){if(c&1&&Dt(e,7),c&2){let u;J(u=ee())&&(d._text=u.first)}},hostAttrs:["role","option",1,"mat-mdc-option","mdc-list-item"],hostVars:11,hostBindings:function(c,d){c&1&&ge("click",function(){return d._selectViaInteraction()})("keydown",function(p){return d._handleKeydown(p)}),c&2&&(Vn("id",d.id),ve("aria-selected",d.selected)("aria-disabled",d.disabled.toString()),ie("mdc-list-item--selected",d.selected)("mat-mdc-option-multiple",d.multiple)("mat-mdc-option-active",d.active)("mdc-list-item--disabled",d.disabled))},inputs:{value:"value",id:"id",disabled:[2,"disabled","disabled",T]},outputs:{onSelectionChange:"onSelectionChange"},exportAs:["matOption"],ngContentSelectors:i,decls:8,vars:5,consts:[["text",""],["aria-hidden","true",1,"mat-mdc-option-pseudo-checkbox",3,"disabled","state"],[1,"mdc-list-item__primary-text"],["state","checked","aria-hidden","true","appearance","minimal",1,"mat-mdc-option-pseudo-checkbox",3,"disabled"],[1,"cdk-visually-hidden"],["aria-hidden","true","mat-ripple","",1,"mat-mdc-option-ripple","mat-focus-indicator",3,"matRippleTrigger","matRippleDisabled"]],template:function(c,d){c&1&&(De(r),B(0,o,1,2,"mat-pseudo-checkbox",1),q(1),b(2,"span",2,0),q(4,1),h(),B(5,a,1,1,"mat-pseudo-checkbox",3),B(6,s,2,1,"span",4),ye(7,"div",5)),c&2&&(U(d.multiple?0:-1),_(5),U(!d.multiple&&d.selected&&!d.hideSingleSelectionIndicator?5:-1),_(),U(d.group&&d.group._inert?6:-1),_(),he("matRippleTrigger",d._getHostElement())("matRippleDisabled",d.disabled||d.disableRipple))},dependencies:[CD,go],styles:[`.mat-mdc-option {
  -webkit-user-select: none;
  user-select: none;
  -moz-osx-font-smoothing: grayscale;
  -webkit-font-smoothing: antialiased;
  display: flex;
  position: relative;
  align-items: center;
  justify-content: flex-start;
  overflow: hidden;
  min-height: 48px;
  padding: 0 16px;
  cursor: pointer;
  -webkit-tap-highlight-color: transparent;
  color: var(--%NS%mat-option-label-text-color, var(--%NS%mat-sys-on-surface));
  font-family: var(--%NS%mat-option-label-text-font, var(--%NS%mat-sys-label-large-font));
  line-height: var(--%NS%mat-option-label-text-line-height, var(--%NS%mat-sys-label-large-line-height));
  font-size: var(--%NS%mat-option-label-text-size, var(--%NS%mat-sys-body-large-size));
  letter-spacing: var(--%NS%mat-option-label-text-tracking, var(--%NS%mat-sys-label-large-tracking));
  font-weight: var(--%NS%mat-option-label-text-weight, var(--%NS%mat-sys-body-large-weight));
}
.mat-mdc-option:hover:not(.mdc-list-item--disabled) {
  background-color: var(--%NS%mat-option-hover-state-layer-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) calc(var(--%NS%mat-sys-hover-state-layer-opacity) * 100%), transparent));
}
.mat-mdc-option:focus.mdc-list-item, .mat-mdc-option.mat-mdc-option-active.mdc-list-item {
  background-color: var(--%NS%mat-option-focus-state-layer-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) calc(var(--%NS%mat-sys-focus-state-layer-opacity) * 100%), transparent));
  outline: 0;
}
.mat-mdc-option.mdc-list-item--%NS%selected:not(.mdc-list-item--disabled):not(.mat-mdc-option-active, .mat-mdc-option-multiple, :focus, :hover) {
  background-color: var(--%NS%mat-option-selected-state-layer-color, var(--%NS%mat-sys-secondary-container));
}
.mat-mdc-option.mdc-list-item--%NS%selected:not(.mdc-list-item--disabled):not(.mat-mdc-option-active, .mat-mdc-option-multiple, :focus, :hover) .mdc-list-item__primary-text {
  color: var(--%NS%mat-option-selected-state-label-text-color, var(--%NS%mat-sys-on-secondary-container));
}
.mat-mdc-option .mat-pseudo-checkbox {
  --%NS%mat-pseudo-checkbox-minimal-selected-checkmark-color: var(--%NS%mat-option-selected-state-label-text-color, var(--%NS%mat-sys-on-secondary-container));
}
.mat-mdc-option.mdc-list-item {
  align-items: center;
  background: transparent;
}
.mat-mdc-option.mdc-list-item--disabled {
  cursor: default;
  pointer-events: none;
}
.mat-mdc-option.mdc-list-item--disabled .mat-mdc-option-pseudo-checkbox, .mat-mdc-option.mdc-list-item--disabled .mdc-list-item__primary-text, .mat-mdc-option.mdc-list-item--disabled > mat-icon {
  opacity: 0.38;
}
.mat-mdc-optgroup .mat-mdc-option:not(.mat-mdc-option-multiple) {
  padding-left: 32px;
}
[dir=rtl] .mat-mdc-optgroup .mat-mdc-option:not(.mat-mdc-option-multiple) {
  padding-left: 16px;
  padding-right: 32px;
}
.mat-mdc-option .mat-icon,
.mat-mdc-option .mat-pseudo-checkbox-full {
  margin-right: 16px;
  flex-shrink: 0;
}
[dir=rtl] .mat-mdc-option .mat-icon,
[dir=rtl] .mat-mdc-option .mat-pseudo-checkbox-full {
  margin-right: 0;
  margin-left: 16px;
}
.mat-mdc-option .mat-pseudo-checkbox-minimal {
  margin-left: 16px;
  flex-shrink: 0;
}
[dir=rtl] .mat-mdc-option .mat-pseudo-checkbox-minimal {
  margin-right: 16px;
  margin-left: 0;
}
.mat-mdc-option .mat-mdc-option-ripple {
  top: 0;
  left: 0;
  right: 0;
  bottom: 0;
  position: absolute;
  pointer-events: none;
}
.mat-mdc-option .mdc-list-item__primary-text {
  white-space: normal;
  font-size: inherit;
  font-weight: inherit;
  letter-spacing: inherit;
  line-height: inherit;
  font-family: inherit;
  text-decoration: inherit;
  text-transform: inherit;
  margin-right: auto;
}
[dir=rtl] .mat-mdc-option .mdc-list-item__primary-text {
  margin-right: 0;
  margin-left: auto;
}
@media (forced-colors: active) {
  .mat-mdc-option.mdc-list-item--%NS%selected:not(:has(.mat-mdc-option-pseudo-checkbox))::after {
    content: "";
    position: absolute;
    top: 50%;
    right: 16px;
    transform: translateY(-50%);
    width: 10px;
    height: 0;
    border-bottom: solid 10px;
    border-radius: 10px;
  }
  [dir=rtl] .mat-mdc-option.mdc-list-item--%NS%selected:not(:has(.mat-mdc-option-pseudo-checkbox))::after {
    right: auto;
    left: 16px;
  }
}

.mat-mdc-option-multiple {
  --%NS%mat-list-list-item-selected-container-color: var(--%NS%mat-list-list-item-container-color, transparent);
}

.mat-mdc-option-active .mat-focus-indicator::before {
  content: "";
}
`],encapsulation:2})})()}return t})();function wD(t,n,e){if(e.length){let r=n.toArray(),i=e.toArray(),o=0;for(let a=0;a<t+1;a++)r[a].group&&r[a].group===i[o]&&o++;return o}return 0}function SD(t,n,e,r){return t<e?t:t+n>e+r?Math.max(0,t-r+n):e}var ED=(()=>{class t{static \u0275fac=function(r){return new(r||t)};static \u0275mod=j({type:t});static \u0275inj=L({imports:[xe]})}return t})();var Av=(()=>{class t{static \u0275fac=function(r){return new(r||t)};static \u0275mod=j({type:t});static \u0275inj=L({imports:[Ma,ED,za,xe]})}return t})();var GP=new v("mat-select-scroll-strategy",{providedIn:"root",factory:()=>{let t=f(pe);return()=>ic(t)}}),qP=new v("MAT_SELECT_CONFIG"),YP=new v("MatSelectTrigger"),Rv=class{source;value;constructor(n,e){this.source=n,this.value=e}},DD=(()=>{class t{_viewportRuler=f(wo);_changeDetectorRef=f(Ve);_elementRef=f(V);_dir=f(kn,{optional:!0});_idGenerator=f(tt);_renderer=f(Te);_parentFormField=f(Xl,{optional:!0});ngControl=f(Nn,{self:!0,optional:!0});_liveAnnouncer=f(Mb);_defaultOptions=f(qP,{optional:!0});_animationsDisabled=_t();_popoverLocation;_initialized=new D;_cleanupDetach;options;optionGroups;customTrigger;_positions=[{originX:"start",originY:"bottom",overlayX:"start",overlayY:"top"},{originX:"end",originY:"bottom",overlayX:"end",overlayY:"top"},{originX:"start",originY:"top",overlayX:"start",overlayY:"bottom",panelClass:"mat-mdc-select-panel-above"},{originX:"end",originY:"top",overlayX:"end",overlayY:"bottom",panelClass:"mat-mdc-select-panel-above"}];_scrollOptionIntoView(e){let r=this.options.toArray()[e];if(r){let i=this.panel.nativeElement,o=wD(e,this.options,this.optionGroups),a=r._getHostElement();e===0&&o===1?i.scrollTop=0:i.scrollTop=SD(a.offsetTop,a.offsetHeight,i.scrollTop,i.offsetHeight)}}_positioningSettled(){this._scrollOptionIntoView(this._keyManager.activeItemIndex||0)}_getChangeEvent(e){return new Rv(this,e)}_scrollStrategyFactory=f(GP);_panelOpen=!1;_compareWith=(e,r)=>e===r;_uid=this._idGenerator.getId("mat-select-");_triggerAriaLabelledBy=null;_previousControl;_destroy=new D;_errorStateTracker;stateChanges=new D;disableAutomaticLabeling=!0;userAriaDescribedBy;_selectionModel;_keyManager;_preferredOverlayOrigin;_overlayWidth;_onChange=()=>{};_onTouched=()=>{};_valueId=this._idGenerator.getId("mat-select-value-");_scrollStrategy;_overlayPanelClass=this._defaultOptions?.overlayPanelClass||"";get focused(){return this._focused||this._panelOpen}_focused=!1;controlType="mat-select";trigger;panel;_overlayDir;panelClass;disabled=!1;get disableRipple(){return this._disableRipple()}set disableRipple(e){this._disableRipple.set(e)}_disableRipple=Z(!1);tabIndex=0;get hideSingleSelectionIndicator(){return this._hideSingleSelectionIndicator}set hideSingleSelectionIndicator(e){this._hideSingleSelectionIndicator=e,this._syncParentProperties()}_hideSingleSelectionIndicator=this._defaultOptions?.hideSingleSelectionIndicator??!1;get placeholder(){return this._placeholder}set placeholder(e){this._placeholder=e,this.stateChanges.next()}_placeholder;get required(){return this._required??this.ngControl?.control?.hasValidator($e.required)??!1}set required(e){this._required=e,this.stateChanges.next()}_required;get multiple(){return this._multiple}set multiple(e){this._selectionModel,this._multiple=e}_multiple=!1;disableOptionCentering=this._defaultOptions?.disableOptionCentering??!1;get compareWith(){return this._compareWith}set compareWith(e){this._compareWith=e,this._selectionModel&&this._initializeSelection()}get value(){return this._value}set value(e){this._assignValue(e)&&this._onChange(e)}_value;ariaLabel="";ariaLabelledby;get errorStateMatcher(){return this._errorStateTracker.matcher}set errorStateMatcher(e){this._errorStateTracker.matcher=e}typeaheadDebounceInterval;sortComparator;get id(){return this._id}set id(e){this._id=e||this._uid,this.stateChanges.next()}_id;get errorState(){return this._errorStateTracker.errorState}set errorState(e){this._errorStateTracker.errorState=e}panelWidth=this._defaultOptions&&typeof this._defaultOptions.panelWidth<"u"?this._defaultOptions.panelWidth:"auto";canSelectNullableOptions=this._defaultOptions?.canSelectNullableOptions??!1;optionSelectionChanges=Ni(()=>{let e=this.options;return e?e.changes.pipe(gn(e),xt(()=>fr(...e.map(r=>r.onSelectionChange)))):this._initialized.pipe(xt(()=>this.optionSelectionChanges))});openedChange=new F;_openedStream=this.openedChange.pipe(we(e=>e),ce(()=>{}));_closedStream=this.openedChange.pipe(we(e=>!e),ce(()=>{}));selectionChange=new F;valueChange=new F;constructor(){let e=f(Pf),r=f(_o,{optional:!0}),i=f(xo,{optional:!0}),o=f(new Sn("tabindex"),{optional:!0}),a=f(oc,{optional:!0}),s=f(Pa,{optional:!0,self:!0});this.ngControl&&(this.ngControl.valueAccessor=this),this._defaultOptions?.typeaheadDebounceInterval!=null&&(this.typeaheadDebounceInterval=this._defaultOptions.typeaheadDebounceInterval),this._errorStateTracker=new La(e,s||this.ngControl,i,r,this.stateChanges),this._scrollStrategy=this._scrollStrategyFactory(),this.tabIndex=o==null?0:parseInt(o)||0,this._popoverLocation=a?.usePopover===!1?null:"inline",this.id=this.id}ngOnInit(){this._selectionModel=new ec(this.multiple),this.stateChanges.next(),this._viewportRuler.change().pipe(pt(this._destroy)).subscribe(()=>{this.panelOpen&&(this._overlayWidth=this._getOverlayWidth(this._preferredOverlayOrigin),this._changeDetectorRef.detectChanges())})}ngAfterContentInit(){this._initialized.next(),this._initialized.complete(),this._initKeyManager(),this._selectionModel.changed.pipe(pt(this._destroy)).subscribe(e=>{e.added.forEach(r=>r.select()),e.removed.forEach(r=>r.deselect())}),this.options.changes.pipe(gn(null),pt(this._destroy)).subscribe(()=>{this._resetOptions(),this._initializeSelection()})}ngDoCheck(){let e=this._getTriggerAriaLabelledby(),r=this.ngControl;if(e!==this._triggerAriaLabelledBy){let i=this._elementRef.nativeElement;this._triggerAriaLabelledBy=e,e?i.setAttribute("aria-labelledby",e):i.removeAttribute("aria-labelledby")}r&&(this._previousControl!==r.control&&(this._previousControl!==void 0&&r.disabled!==null&&r.disabled!==this.disabled&&(this.disabled=r.disabled),this._previousControl=r.control),this.updateErrorState())}ngOnChanges(e){(e.disabled||e.userAriaDescribedBy)&&this.stateChanges.next(),e.typeaheadDebounceInterval&&this._keyManager&&this._keyManager.withTypeAhead(this.typeaheadDebounceInterval),e.panelClass&&this.panelClass instanceof Set&&(this.panelClass=Array.from(this.panelClass))}ngOnDestroy(){this._cleanupDetach?.(),this._keyManager?.destroy(),this._destroy.next(),this._destroy.complete(),this.stateChanges.complete()}toggle(){this.panelOpen?this.close():this.open()}open(){this._canOpen()&&(this._parentFormField&&(this._preferredOverlayOrigin=this._parentFormField.getConnectedOverlayOrigin()),this._cleanupDetach?.(),this._overlayWidth=this._getOverlayWidth(this._preferredOverlayOrigin),this._panelOpen=!0,this._overlayDir.positionChange.pipe(Wt(1)).subscribe(()=>{this._changeDetectorRef.detectChanges(),this._positioningSettled()}),this._overlayDir.attachOverlay(),this._keyManager.withHorizontalOrientation(null),this._highlightCorrectOption(),this._changeDetectorRef.markForCheck(),this.stateChanges.next(),Promise.resolve().then(()=>this.openedChange.emit(!0)))}close(){this._panelOpen&&(this._panelOpen=!1,this._exitAndDetach(),this._keyManager.withHorizontalOrientation(this._isRtl()?"rtl":"ltr"),this._changeDetectorRef.markForCheck(),this._onTouched(),this.stateChanges.next(),Promise.resolve().then(()=>this.openedChange.emit(!1)))}_exitAndDetach(){if(this._animationsDisabled||!this.panel){this._detachOverlay();return}this._cleanupDetach?.(),this._cleanupDetach=()=>{r(),clearTimeout(i),this._cleanupDetach=void 0};let e=this.panel.nativeElement,r=this._renderer.listen(e,"animationend",o=>{o.animationName==="_mat-select-exit"&&(this._cleanupDetach?.(),this._detachOverlay())}),i=setTimeout(()=>{this._cleanupDetach?.(),this._detachOverlay()},200);e.classList.add("mat-select-panel-exit")}_detachOverlay(){this._overlayDir.detachOverlay(),this._changeDetectorRef.markForCheck()}writeValue(e){this._assignValue(e)}registerOnChange(e){this._onChange=e}registerOnTouched(e){this._onTouched=e}setDisabledState(e){this.disabled=e,this._changeDetectorRef.markForCheck(),this.stateChanges.next()}get panelOpen(){return this._panelOpen}get selected(){return this.multiple?this._selectionModel?.selected||[]:this._selectionModel?.selected[0]}get triggerValue(){if(this.empty)return"";if(this._multiple){let e=this._selectionModel.selected.map(r=>r.viewValue);return this._isRtl()&&e.reverse(),e.join(", ")}return this._selectionModel.selected[0].viewValue}updateErrorState(){this._errorStateTracker.updateErrorState()}_isRtl(){return this._dir?this._dir.value==="rtl":!1}_handleKeydown(e){this.disabled||(this.panelOpen?this._handleOpenKeydown(e):this._handleClosedKeydown(e))}_handleClosedKeydown(e){let r=e.keyCode,i=r===40||r===38||r===37||r===39,o=r===13||r===32,a=this._keyManager;if(!a.isTyping()&&o&&!Mn(e)||(this.multiple||e.altKey)&&i)e.preventDefault(),this.open();else if(!this.multiple){let s=this.selected;a.onKeydown(e);let l=this.selected;l&&s!==l&&this._liveAnnouncer.announce(l.viewValue,1e4)}}_handleOpenKeydown(e){let r=this._keyManager,i=e.keyCode,o=i===40||i===38,a=r.isTyping();if(o&&e.altKey)e.preventDefault(),this.close();else if(!a&&(i===13||i===32)&&r.activeItem&&!Mn(e))e.preventDefault(),r.activeItem._selectViaInteraction();else if(!a&&this._multiple&&i===65&&e.ctrlKey){e.preventDefault();let s=this.options.some(l=>!l.disabled&&!l.selected);this.options.forEach(l=>{l.disabled||(s?l.select():l.deselect())})}else{let s=r.activeItemIndex;r.onKeydown(e),this._multiple&&o&&e.shiftKey&&r.activeItem&&r.activeItemIndex!==s&&r.activeItem._selectViaInteraction()}}_handleOverlayKeydown(e){e.keyCode===27&&!Mn(e)&&(e.preventDefault(),this.close())}_onFocus(){this.disabled||(this._focused=!0,this.stateChanges.next())}_onBlur(){this._focused=!1,this._keyManager?.cancelTypeahead(),!this.disabled&&!this.panelOpen&&(this._onTouched(),this._changeDetectorRef.markForCheck(),this.stateChanges.next())}get empty(){return!this._selectionModel||this._selectionModel.isEmpty()}_initializeSelection(){Promise.resolve().then(()=>{this.ngControl&&(this._value=this.ngControl.value),this._setSelectionByValue(this._value),this.stateChanges.next()})}_setSelectionByValue(e){if(this.options.forEach(r=>r.setInactiveStyles()),this._selectionModel.clear(),this.multiple&&e)Array.isArray(e),e.forEach(r=>this._selectOptionByValue(r)),this._sortValues();else{let r=this._selectOptionByValue(e);r?this._keyManager.updateActiveItem(r):this.panelOpen||this._keyManager.updateActiveItem(-1)}this._changeDetectorRef.markForCheck()}_selectOptionByValue(e){let r=this.options.find(i=>{if(this._selectionModel.isSelected(i))return!1;try{return(i.value!=null||this.canSelectNullableOptions)&&this._compareWith(i.value,e)}catch{return!1}});return r&&this._selectionModel.select(r),r}_assignValue(e){return e!==this._value||this._multiple&&Array.isArray(e)?(this.options&&this._setSelectionByValue(e),this._value=e,!0):!1}_skipPredicate=e=>this.panelOpen?!1:e.disabled;_getOverlayWidth(e){return this.panelWidth==="auto"?(e instanceof Ha?e.elementRef:e||this._elementRef).nativeElement.getBoundingClientRect().width:this.panelWidth===null?"":this.panelWidth}_syncParentProperties(){if(this.options)for(let e of this.options)e._changeDetectorRef.markForCheck()}_initKeyManager(){this._keyManager=new Rl(this.options).withTypeAhead(this.typeaheadDebounceInterval).withVerticalOrientation().withHorizontalOrientation(this._isRtl()?"rtl":"ltr").withHomeAndEnd().withPageUpDown().withAllowedModifierKeys(["shiftKey"]).skipPredicate(this._skipPredicate),this._keyManager.tabOut.subscribe(()=>{this.panelOpen&&(!this.multiple&&this._keyManager.activeItem&&this._keyManager.activeItem._selectViaInteraction(),this.focus(),this.close())}),this._keyManager.change.subscribe(()=>{this._panelOpen&&this.panel?this._scrollOptionIntoView(this._keyManager.activeItemIndex||0):!this._panelOpen&&!this.multiple&&this._keyManager.activeItem&&this._keyManager.activeItem._selectViaInteraction()})}_resetOptions(){let e=fr(this.options.changes,this._destroy);this.optionSelectionChanges.pipe(pt(e)).subscribe(r=>{this._onSelect(r.source,r.isUserInput),r.isUserInput&&!this.multiple&&this._panelOpen&&(this.close(),this.focus())}),fr(...this.options.map(r=>r._stateChanges)).pipe(pt(e)).subscribe(()=>{this._changeDetectorRef.detectChanges(),this.stateChanges.next()})}_onSelect(e,r){let i=this._selectionModel.isSelected(e);!this.canSelectNullableOptions&&e.value==null&&!this._multiple?(e.deselect(),this._selectionModel.clear(),this.value!=null&&this._propagateChanges(e.value)):(i!==e.selected&&(e.selected?this._selectionModel.select(e):this._selectionModel.deselect(e)),r&&this._keyManager.setActiveItem(e),this.multiple&&(this._sortValues(),r&&this.focus())),i!==this._selectionModel.isSelected(e)&&this._propagateChanges(),this.stateChanges.next()}_sortValues(){if(this.multiple){let e=this.options.toArray();this._selectionModel.sort((r,i)=>this.sortComparator?this.sortComparator(r,i,e):e.indexOf(r)-e.indexOf(i)),this.stateChanges.next()}}_propagateChanges(e){let r;this.multiple?r=this.selected.map(i=>i.value):r=this.selected?this.selected.value:e,this._value=r,this.valueChange.emit(r),this._onChange(r),this.selectionChange.emit(this._getChangeEvent(r)),this._changeDetectorRef.markForCheck()}_highlightCorrectOption(){if(this._keyManager)if(this.empty){let e=-1;for(let r=0;r<this.options.length;r++)if(!this.options.get(r).disabled){e=r;break}this._keyManager.setActiveItem(e)}else this._keyManager.setActiveItem(this._selectionModel.selected[0])}_canOpen(){return!this._panelOpen&&!this.disabled&&this.options?.length>0&&!!this._overlayDir}focus(e){this._elementRef.nativeElement.focus(e)}_getPanelAriaLabelledby(){if(this.ariaLabel)return null;let e=this._parentFormField?.getLabelId()||null,r=e?e+" ":"";return this.ariaLabelledby?r+this.ariaLabelledby:e}_getAriaActiveDescendant(){return this.panelOpen&&this._keyManager&&this._keyManager.activeItem?this._keyManager.activeItem.id:null}_getTriggerAriaLabelledby(){if(this.ariaLabel)return null;let e=this._parentFormField?.getLabelId()||"";return this.ariaLabelledby&&(e+=" "+this.ariaLabelledby),e||(e=this._valueId),e}get describedByIds(){return this._elementRef.nativeElement.getAttribute("aria-describedby")?.split(" ")||[]}setDescribedByIds(e){let r=this._elementRef.nativeElement;e.length?r.setAttribute("aria-describedby",e.join(" ")):r.removeAttribute("aria-describedby")}onContainerClick(e){let r=Mt(e);r&&(r.tagName==="MAT-OPTION"||r.classList.contains("cdk-overlay-backdrop")||r.closest(".mat-mdc-select-panel"))||(this.focus(),this.open())}get shouldLabelFloat(){return this.panelOpen||!this.empty||this.focused&&!!this.placeholder}static \u0275fac=function(r){return new(r||t)};static \u0275cmp=(function(){let e=["trigger"],r=["panel"],i=[[["mat-select-trigger"]],"*"],o=["mat-select-trigger","*"];function a(u,p){if(u&1&&(b(0,"span",4),x(1),h()),u&2){let m=z();_(),Bt(m.placeholder)}}function s(u,p){u&1&&q(0)}function l(u,p){if(u&1&&(b(0,"span",11),x(1),h()),u&2){let m=z(2);_(),Bt(m.triggerValue)}}function c(u,p){if(u&1&&(b(0,"span",5),B(1,s,1,0)(2,l,2,1,"span",11),h()),u&2){let m=z();_(),U(m.customTrigger?1:2)}}function d(u,p){if(u&1){let m=qt();b(0,"div",12,1),ge("keydown",function(C){qe(m);let E=z();return Ye(E._handleKeydown(C))}),q(2,1),h()}if(u&2){let m=z();Yt(m.panelClass),ie("mat-select-panel-animations-enabled",!m._animationsDisabled)("mat-primary",m._parentFormField?.color==="primary")("mat-accent",m._parentFormField?.color==="accent")("mat-warn",m._parentFormField?.color==="warn")("mat-undefined",!m._parentFormField?.color),ve("id",m.id+"-panel")("aria-multiselectable",m.multiple)("aria-label",m.ariaLabel||null)("aria-labelledby",m._getPanelAriaLabelledby())}}return k({type:t,selectors:[["mat-select"]],contentQueries:function(p,m,g){if(p&1&&Et(g,YP,5)(g,za,5)(g,Tv,5),p&2){let C;J(C=ee())&&(m.customTrigger=C.first),J(C=ee())&&(m.options=C),J(C=ee())&&(m.optionGroups=C)}},viewQuery:function(p,m){if(p&1&&Dt(e,5)(r,5)(Qf,5),p&2){let g;J(g=ee())&&(m.trigger=g.first),J(g=ee())&&(m.panel=g.first),J(g=ee())&&(m._overlayDir=g.first)}},hostAttrs:["role","combobox","aria-haspopup","listbox",1,"mat-mdc-select"],hostVars:21,hostBindings:function(p,m){p&1&&ge("keydown",function(C){return m._handleKeydown(C)})("focus",function(){return m._onFocus()})("blur",function(){return m._onBlur()}),p&2&&(ve("id",m.id)("tabindex",m.disabled?-1:m.tabIndex)("aria-controls",m.panelOpen?m.id+"-panel":null)("aria-expanded",m.panelOpen)("aria-label",m.ariaLabel||null)("aria-required",m.required.toString())("aria-disabled",m.disabled.toString())("aria-invalid",m.errorState)("aria-activedescendant",m._getAriaActiveDescendant()),ie("mat-mdc-select-disabled",m.disabled)("mat-mdc-select-invalid",m.errorState)("mat-mdc-select-required",m.required)("mat-mdc-select-empty",m.empty)("mat-mdc-select-multiple",m.multiple)("mat-select-open",m.panelOpen))},inputs:{userAriaDescribedBy:[0,"aria-describedby","userAriaDescribedBy"],panelClass:"panelClass",disabled:[2,"disabled","disabled",T],disableRipple:[2,"disableRipple","disableRipple",T],tabIndex:[2,"tabIndex","tabIndex",u=>u==null?0:bt(u)],hideSingleSelectionIndicator:[2,"hideSingleSelectionIndicator","hideSingleSelectionIndicator",T],placeholder:"placeholder",required:[2,"required","required",T],multiple:[2,"multiple","multiple",T],disableOptionCentering:[2,"disableOptionCentering","disableOptionCentering",T],compareWith:"compareWith",value:"value",ariaLabel:[0,"aria-label","ariaLabel"],ariaLabelledby:[0,"aria-labelledby","ariaLabelledby"],errorStateMatcher:"errorStateMatcher",typeaheadDebounceInterval:[2,"typeaheadDebounceInterval","typeaheadDebounceInterval",bt],sortComparator:"sortComparator",id:"id",panelWidth:"panelWidth",canSelectNullableOptions:[2,"canSelectNullableOptions","canSelectNullableOptions",T]},outputs:{openedChange:"openedChange",_openedStream:"opened",_closedStream:"closed",selectionChange:"selectionChange",valueChange:"valueChange"},exportAs:["matSelect"],features:[_e([{provide:Zl,useExisting:t},{provide:Nv,useExisting:t}]),Le],ngContentSelectors:o,decls:11,vars:10,consts:[["fallbackOverlayOrigin","cdkOverlayOrigin","trigger",""],["panel",""],["cdk-overlay-origin","",1,"mat-mdc-select-trigger",3,"click"],[1,"mat-mdc-select-value"],[1,"mat-mdc-select-placeholder","mat-mdc-select-min-line"],[1,"mat-mdc-select-value-text"],[1,"mat-mdc-select-arrow-wrapper"],[1,"mat-mdc-select-arrow"],["viewBox","0 0 24 24","width","24px","height","24px","focusable","false","aria-hidden","true"],["d","M7 10l5 5 5-5z"],["cdk-connected-overlay","","cdkConnectedOverlayHasBackdrop","","cdkConnectedOverlayBackdropClass","cdk-overlay-transparent-backdrop",3,"detach","backdropClick","overlayKeydown","cdkConnectedOverlayDisableClose","cdkConnectedOverlayPanelClass","cdkConnectedOverlayScrollStrategy","cdkConnectedOverlayOrigin","cdkConnectedOverlayPositions","cdkConnectedOverlayWidth","cdkConnectedOverlayFlexibleDimensions","cdkConnectedOverlayUsePopover"],[1,"mat-mdc-select-min-line"],["role","listbox","tabindex","-1",1,"mat-mdc-select-panel","mdc-menu-surface","mdc-menu-surface--open",3,"keydown"]],template:function(p,m){if(p&1&&(De(i),b(0,"div",2,0),ge("click",function(){return m.open()}),b(3,"div",3),B(4,a,2,1,"span",4)(5,c,3,1,"span",5),h(),b(6,"div",6)(7,"div",7),ni(),b(8,"svg",8),ye(9,"path",9),h()()()(),cn(10,d,3,16,"ng-template",10),ge("detach",function(){return m.close()})("backdropClick",function(){return m.close()})("overlayKeydown",function(C){return m._handleOverlayKeydown(C)})),p&2){let g=mt(1);_(3),ve("id",m._valueId),_(),U(m.empty?4:5),_(6),he("cdkConnectedOverlayDisableClose",!0)("cdkConnectedOverlayPanelClass",m._overlayPanelClass)("cdkConnectedOverlayScrollStrategy",m._scrollStrategy)("cdkConnectedOverlayOrigin",m._preferredOverlayOrigin||g)("cdkConnectedOverlayPositions",m._positions)("cdkConnectedOverlayWidth",m._overlayWidth)("cdkConnectedOverlayFlexibleDimensions",!0)("cdkConnectedOverlayUsePopover",m._popoverLocation)}},dependencies:[Ha,Qf],styles:[`@keyframes _mat-select-enter {
  from {
    opacity: 0;
    transform: scaleY(0.8);
  }
  to {
    opacity: 1;
    transform: none;
  }
}
@keyframes _mat-select-exit {
  from {
    opacity: 1;
  }
  to {
    opacity: 0;
  }
}
.mat-mdc-select {
  display: inline-block;
  width: 100%;
  outline: none;
  -moz-osx-font-smoothing: grayscale;
  -webkit-font-smoothing: antialiased;
  color: var(--%NS%mat-select-enabled-trigger-text-color, var(--%NS%mat-sys-on-surface));
  font-family: var(--%NS%mat-select-trigger-text-font, var(--%NS%mat-sys-body-large-font));
  line-height: var(--%NS%mat-select-trigger-text-line-height, var(--%NS%mat-sys-body-large-line-height));
  font-size: var(--%NS%mat-select-trigger-text-size, var(--%NS%mat-sys-body-large-size));
  font-weight: var(--%NS%mat-select-trigger-text-weight, var(--%NS%mat-sys-body-large-weight));
  letter-spacing: var(--%NS%mat-select-trigger-text-tracking, var(--%NS%mat-sys-body-large-tracking));
}

div.mat-mdc-select-panel {
  box-shadow: var(--%NS%mat-select-container-elevation-shadow, 0px 3px 1px -2px rgba(0, 0, 0, 0.2), 0px 2px 2px 0px rgba(0, 0, 0, 0.14), 0px 1px 5px 0px rgba(0, 0, 0, 0.12));
}

.mat-mdc-select-disabled {
  color: var(--%NS%mat-select-disabled-trigger-text-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 38%, transparent));
}
.mat-mdc-select-disabled .mat-mdc-select-placeholder {
  color: var(--%NS%mat-select-disabled-trigger-text-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 38%, transparent));
}

.mat-mdc-select-trigger {
  display: inline-flex;
  align-items: center;
  cursor: pointer;
  position: relative;
  box-sizing: border-box;
  width: 100%;
}
.mat-mdc-select-disabled .mat-mdc-select-trigger {
  -webkit-user-select: none;
  user-select: none;
  cursor: default;
}

.mat-mdc-select-value {
  width: 100%;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}

.mat-mdc-select-value-text {
  white-space: nowrap;
  overflow: hidden;
  text-overflow: ellipsis;
}

.mat-mdc-select-arrow-wrapper {
  height: 24px;
  flex-shrink: 0;
  display: inline-flex;
  align-items: center;
}
.mat-form-field-appearance-fill .mdc-text-field--no-label .mat-mdc-select-arrow-wrapper {
  transform: none;
}

.mat-mdc-form-field .mat-mdc-select.mat-mdc-select-invalid .mat-mdc-select-arrow,
.mat-form-field-invalid:not(.mat-form-field-disabled) .mat-mdc-form-field-infix::after {
  color: var(--%NS%mat-select-invalid-arrow-color, var(--%NS%mat-sys-error));
}

.mat-mdc-select-arrow {
  width: 10px;
  height: 5px;
  position: relative;
  color: var(--%NS%mat-select-enabled-arrow-color, var(--%NS%mat-sys-on-surface-variant));
}
.mat-mdc-form-field.mat-focused .mat-mdc-select-arrow {
  color: var(--%NS%mat-select-focused-arrow-color, var(--%NS%mat-sys-primary));
}
.mat-mdc-form-field .mat-mdc-select.mat-mdc-select-disabled .mat-mdc-select-arrow {
  color: var(--%NS%mat-select-disabled-arrow-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 38%, transparent));
}
.mat-select-open .mat-mdc-select-arrow {
  transform: rotate(180deg);
}
.mat-form-field-animations-enabled .mat-mdc-select-arrow {
  transition: transform 80ms linear;
}
.mat-mdc-select-arrow svg {
  fill: currentColor;
  position: absolute;
  top: 50%;
  left: 50%;
  transform: translate(-50%, -50%);
}
@media (forced-colors: active) {
  .mat-mdc-select-arrow svg {
    fill: CanvasText;
  }
  .mat-mdc-select-disabled .mat-mdc-select-arrow svg {
    fill: GrayText;
  }
}

div.mat-mdc-select-panel {
  width: 100%;
  max-height: 275px;
  outline: 0;
  overflow: auto;
  padding: 8px 0;
  box-sizing: border-box;
  transform-origin: top center;
  border-radius: 0 0 4px 4px;
  position: relative;
  background-color: var(--%NS%mat-select-panel-background-color, var(--%NS%mat-sys-surface-container));
}
.mat-mdc-select-panel-above div.mat-mdc-select-panel {
  border-radius: 4px 4px 0 0;
  transform-origin: bottom center;
}
@media (forced-colors: active) {
  div.mat-mdc-select-panel {
    outline: solid 1px;
  }
}

.mat-select-panel-animations-enabled {
  animation: _mat-select-enter 120ms cubic-bezier(0, 0, 0.2, 1) forwards;
}
.mat-select-panel-animations-enabled.mat-select-panel-exit {
  animation: _mat-select-exit 100ms linear forwards;
}

.mat-mdc-select-placeholder {
  transition: color 400ms 133.3333333333ms cubic-bezier(0.25, 0.8, 0.25, 1);
  color: var(--%NS%mat-select-placeholder-text-color, var(--%NS%mat-sys-on-surface-variant));
}
.mat-mdc-form-field:not(.mat-form-field-animations-enabled) .mat-mdc-select-placeholder, ._mat-animation-noopable .mat-mdc-select-placeholder {
  transition: none;
}
.mat-form-field-hide-placeholder .mat-mdc-select-placeholder {
  color: transparent;
  -webkit-text-fill-color: transparent;
  transition: none;
  display: block;
}

.mat-mdc-form-field-type-mat-select:not(.mat-form-field-disabled) .mat-mdc-text-field-wrapper {
  cursor: pointer;
}
.mat-mdc-form-field-type-mat-select.mat-form-field-appearance-fill .mat-mdc-floating-label {
  max-width: calc(100% - 18px);
}
.mat-mdc-form-field-type-mat-select.mat-form-field-appearance-fill .mdc-floating-label--float-above {
  max-width: calc(100% / 0.75 - 24px);
}
.mat-mdc-form-field-type-mat-select.mat-form-field-appearance-outline .mdc-notched-outline__notch {
  max-width: calc(100% - 60px);
}
.mat-mdc-form-field-type-mat-select.mat-form-field-appearance-outline .mdc-text-field--label-floating .mdc-notched-outline__notch {
  max-width: calc(100% - 24px);
}

.mat-mdc-select-min-line:empty::before {
  content: " ";
  white-space: pre;
  width: 1px;
  display: inline-block;
  visibility: hidden;
}

.mat-form-field-appearance-fill .mat-mdc-select-arrow-wrapper {
  transform: var(--%NS%mat-select-arrow-transform, translateY(-8px));
}
`],encapsulation:2})})()}return t})();var ID=(()=>{class t{static \u0275fac=function(r){return new(r||t)};static \u0275mod=j({type:t});static \u0275inj=L({imports:[Mv,Av,xe,$f,Un,Av]})}return t})();var Jf=class t{transform(n,e){if(!n)return[];if(!e||e.trim()==="")return n;let r=e.toLowerCase();return n.filter(i=>i.name&&i.name.toLowerCase().includes(r))}static \u0275fac=function(e){return new(e||t)};static \u0275pipe=ia({name:"characterFilter",type:t,pure:!0})};var em=class t{constructor(n){this.http=n}http;url="https://api.disneyapi.dev/character";getAllCharacters(){return this.http.get(this.url)}getCharactersByCategory(n){return this.http.get(this.url+"?name="+n)}static \u0275fac=function(e){return new(e||t)(P(da))};static \u0275prov=re({token:t,factory:t.\u0275fac,providedIn:"root"})};var XP=(t,n)=>n._id;function QP(t,n){if(t&1&&(b(0,"mat-option",5),x(1),h()),t&2){let e=n.$implicit;he("value",e),_(),Bt(e)}}function JP(t,n){if(t&1&&ye(0,"img",9),t&2){let e=z().$implicit;he("src",e.imageUrl)("alt",e.name)}}function eL(t,n){if(t&1&&(b(0,"p")(1,"strong"),x(2,"Elokuvat:"),h(),x(3),h()),t&2){let e=z().$implicit;_(3),Kt(" ",e.films.join(", "))}}function tL(t,n){if(t&1&&(b(0,"p")(1,"strong"),x(2,"TV-sarjat:"),h(),x(3),h()),t&2){let e=z().$implicit;_(3),Kt(" ",e.tvShows.join(", "))}}function nL(t,n){if(t&1&&(b(0,"p")(1,"strong"),x(2,"Pelit:"),h(),x(3),h()),t&2){let e=z().$implicit;_(3),Kt(" ",e.videoGames.join(", "))}}function rL(t,n){if(t&1&&(b(0,"mat-expansion-panel")(1,"mat-expansion-panel-header")(2,"mat-panel-title"),x(3),h(),b(4,"mat-panel-description"),x(5),to(6,"date"),h()(),b(7,"div",8),B(8,JP,1,2,"img",9),b(9,"div"),B(10,eL,4,1,"p"),B(11,tL,4,1,"p"),B(12,nL,4,1,"p"),b(13,"p")(14,"strong"),x(15,"P\xE4ivitetty:"),h(),x(16),to(17,"date"),h()()()()),t&2){let e=n.$implicit;_(3),Kt(" ",e.name," "),_(2),Kt(" Lis\xE4tty: ",Gs(6,7,e.createdAt,"dd.MM.yyyy")," "),_(3),U(e.imageUrl?8:-1),_(2),U(e.films&&e.films.length>0?10:-1),_(),U(e.tvShows&&e.tvShows.length>0?11:-1),_(),U(e.videoGames&&e.videoGames.length>0?12:-1),_(4),Kt(" ",Gs(17,10,e.updatedAt,"dd.MM.yyyy HH:mm"))}}var tm=class t{constructor(n){this.disneyService=n}disneyService;characters=[];searchText="";selectedCategory="";categories=["Princess","Prince","Mouse","Duck","Dog","Cat","Bear"];ngOnInit(){this.loadCharacters()}loadCharacters(){this.selectedCategory===""?this.disneyService.getAllCharacters().subscribe(n=>{this.characters=Array.isArray(n.data)?n.data:n.data?[n.data]:[]}):this.disneyService.getCharactersByCategory(this.selectedCategory).subscribe(n=>{this.characters=Array.isArray(n.data)?n.data:n.data?[n.data]:[]})}onCategoryChange(){this.loadCharacters()}static \u0275fac=function(e){return new(e||t)(R(em))};static \u0275cmp=k({type:t,selectors:[["app-disney"]],decls:20,vars:5,consts:[[1,"container","mt-4"],[1,"filter-bar"],["appearance","outline"],[3,"ngModelChange","selectionChange","ngModel"],["value",""],[3,"value"],["appearance","outline",1,"search-field"],["matInput","","placeholder","Kirjoita hakusana...",3,"ngModelChange","ngModel"],[1,"panel-content"],[1,"char-img",3,"src","alt"]],template:function(e,r){e&1&&(b(0,"div",0)(1,"h2"),x(2,"Disney-hahmot"),h(),b(3,"div",1)(4,"mat-form-field",2)(5,"mat-label"),x(6,"Valitse kategoria"),h(),b(7,"mat-select",3),Je(),Xt("ngModelChange",function(o){return fn(r.selectedCategory,o)||(r.selectedCategory=o),o}),ge("selectionChange",function(){return r.onCategoryChange()}),b(8,"mat-option",4),x(9,"Kaikki hahmot"),h(),er(10,QP,2,2,"mat-option",5,$s),h()(),b(12,"mat-form-field",6)(13,"mat-label"),x(14,"Suodata hahmoja nimell\xE4"),h(),b(15,"input",7),Je(),Xt("ngModelChange",function(o){return fn(r.searchText,o)||(r.searchText=o),o}),h()()(),b(16,"mat-accordion"),er(17,rL,18,13,"mat-expansion-panel",null,XP),to(19,"characterFilter"),h()()),e&2&&(_(7),Zt("ngModel",r.selectedCategory),et(),_(3),tr(r.categories),_(5),Zt("ngModel",r.searchText),et(),_(2),tr(Gs(19,2,r.characters,r.searchText)))},dependencies:[Jt,Rf,bi,Ra,ql,tD,eD,vv,yv,JE,QE,Un,vi,jr,ja,Va,ID,DD,za,Ig,Jf],styles:[".filter-bar[_ngcontent-%COMP%]{display:flex;gap:16px;align-items:center;margin-bottom:20px}.search-field[_ngcontent-%COMP%]{flex:1}.panel-content[_ngcontent-%COMP%]{display:flex;gap:20px;margin-top:10px}.char-img[_ngcontent-%COMP%]{width:120px;border-radius:6px}"]})};var MD=[{path:"hello",component:ff},{path:"calculator",component:gf},{path:"feedback",component:Of},{path:"registration",component:jf},{path:"reactive-registration",component:Bf},{path:"disney",component:tm},{path:"",redirectTo:"/hello",pathMatch:"full"},{path:"**",component:mf}];var kD={providers:[_b(MD),zg()]};var iL=(()=>{class t{static \u0275fac=function(r){return new(r||t)};static \u0275dir=I({type:t,selectors:[["mat-toolbar-row"]],hostAttrs:[1,"mat-toolbar-row"],exportAs:["matToolbarRow"]})}return t})(),ND=(()=>{class t{_elementRef=f(V);_platform=f(Ae);_document=f(K);color;_toolbarRows;ngAfterViewInit(){this._platform.isBrowser&&(this._checkToolbarMixedModes(),this._toolbarRows.changes.subscribe(()=>this._checkToolbarMixedModes()))}_checkToolbarMixedModes(){this._toolbarRows.length}static \u0275fac=function(r){return new(r||t)};static \u0275cmp=(function(){let e=["*",[["mat-toolbar-row"]]];return k({type:t,selectors:[["mat-toolbar"]],contentQueries:function(o,a,s){if(o&1&&Et(s,iL,5),o&2){let l;J(l=ee())&&(a._toolbarRows=l)}},hostAttrs:[1,"mat-toolbar"],hostVars:6,hostBindings:function(o,a){o&2&&(Yt(a.color?"mat-"+a.color:""),ie("mat-toolbar-multiple-rows",a._toolbarRows.length>0)("mat-toolbar-single-row",a._toolbarRows.length===0))},inputs:{color:"color"},exportAs:["matToolbar"],ngContentSelectors:["*","mat-toolbar-row"],decls:2,vars:0,template:function(o,a){o&1&&(De(e),q(0),q(1,1))},styles:[`.mat-toolbar {
  background: var(--%NS%mat-toolbar-container-background-color, var(--%NS%mat-sys-surface));
  color: var(--%NS%mat-toolbar-container-text-color, var(--%NS%mat-sys-on-surface));
}
.mat-toolbar, .mat-toolbar h1, .mat-toolbar h2, .mat-toolbar h3, .mat-toolbar h4, .mat-toolbar h5, .mat-toolbar h6 {
  font-family: var(--%NS%mat-toolbar-title-text-font, var(--%NS%mat-sys-title-large-font));
  font-size: var(--%NS%mat-toolbar-title-text-size, var(--%NS%mat-sys-title-large-size));
  line-height: var(--%NS%mat-toolbar-title-text-line-height, var(--%NS%mat-sys-title-large-line-height));
  font-weight: var(--%NS%mat-toolbar-title-text-weight, var(--%NS%mat-sys-title-large-weight));
  letter-spacing: var(--%NS%mat-toolbar-title-text-tracking, var(--%NS%mat-sys-title-large-tracking));
  margin: 0;
}
@media (forced-colors: active) {
  .mat-toolbar {
    outline: solid 1px;
  }
}
.mat-toolbar .mat-form-field-underline,
.mat-toolbar .mat-form-field-ripple,
.mat-toolbar .mat-focused .mat-form-field-ripple {
  background-color: currentColor;
}
.mat-toolbar .mat-form-field-label,
.mat-toolbar .mat-focused .mat-form-field-label,
.mat-toolbar .mat-select-value,
.mat-toolbar .mat-select-arrow,
.mat-toolbar .mat-form-field.mat-focused .mat-select-arrow {
  color: inherit;
}
.mat-toolbar .mat-input-element {
  caret-color: currentColor;
}
.mat-toolbar .mat-mdc-button-base.mat-mdc-button-base.mat-unthemed {
  --%NS%mat-button-text-label-text-color: var(--%NS%mat-toolbar-container-text-color, var(--%NS%mat-sys-on-surface));
  --%NS%mat-button-outlined-label-text-color: var(--%NS%mat-toolbar-container-text-color, var(--%NS%mat-sys-on-surface));
}

.mat-toolbar-row, .mat-toolbar-single-row {
  display: flex;
  box-sizing: border-box;
  padding: 0 16px;
  width: 100%;
  flex-direction: row;
  align-items: center;
  white-space: nowrap;
  height: var(--%NS%mat-toolbar-standard-height, 64px);
}
@media (max-width: 599px) {
  .mat-toolbar-row, .mat-toolbar-single-row {
    height: var(--%NS%mat-toolbar-mobile-height, 56px);
  }
}

.mat-toolbar-multiple-rows {
  display: flex;
  box-sizing: border-box;
  flex-direction: column;
  width: 100%;
  min-height: var(--%NS%mat-toolbar-standard-height, 64px);
}
@media (max-width: 599px) {
  .mat-toolbar-multiple-rows {
    min-height: var(--%NS%mat-toolbar-mobile-height, 56px);
  }
}
`],encapsulation:2})})()}return t})();var TD=(()=>{class t{static \u0275fac=function(r){return new(r||t)};static \u0275mod=j({type:t});static \u0275inj=L({imports:[xe]})}return t})();function AD(t){return Error(`Unable to find icon with the name "${t}"`)}function aL(){return Error("Could not find HttpClient for use with Angular Material icons. Please add provideHttpClient() to your providers.")}function RD(t){return Error(`The URL provided to MatIconRegistry was not trusted as a resource URL via Angular's DomSanitizer. Attempted URL was "${t}".`)}function OD(t){return Error(`The literal provided to MatIconRegistry was not trusted as safe HTML by Angular's DomSanitizer. Attempted literal was "${t}".`)}var Br=class{url;svgText;options;svgElement=null;constructor(n,e,r){this.url=n,this.svgText=e,this.options=r}},PD=(()=>{class t{_httpClient;_sanitizer;_errorHandler;_document;_svgIconConfigs=new Map;_iconSetConfigs=new Map;_cachedIconsByUrl=new Map;_inProgressUrlFetches=new Map;_fontCssClassesByAlias=new Map;_resolvers=[];_defaultFontSetClass;constructor(e,r,i,o){this._httpClient=e,this._sanitizer=r,this._errorHandler=o,this._document=i}addSvgIcon(e,r,i){return this.addSvgIconInNamespace("",e,r,i)}addSvgIconLiteral(e,r,i){return this.addSvgIconLiteralInNamespace("",e,r,i)}addSvgIconInNamespace(e,r,i,o){return this._addSvgIconConfig(e,r,new Br(i,null,o))}addSvgIconResolver(e){return this._resolvers.push(e),this}addSvgIconLiteralInNamespace(e,r,i,o){let a=this._sanitizer.sanitize(Se.HTML,i);if(!a)throw OD(i);let s=mo(a);return this._addSvgIconConfig(e,r,new Br("",s,o))}addSvgIconSet(e,r){return this.addSvgIconSetInNamespace("",e,r)}addSvgIconSetLiteral(e,r){return this.addSvgIconSetLiteralInNamespace("",e,r)}addSvgIconSetInNamespace(e,r,i){return this._addSvgIconSetConfig(e,new Br(r,null,i))}addSvgIconSetLiteralInNamespace(e,r,i){let o=this._sanitizer.sanitize(Se.HTML,r);if(!o)throw OD(r);let a=mo(o);return this._addSvgIconSetConfig(e,new Br("",a,i))}registerFontClassAlias(e,r=e){return this._fontCssClassesByAlias.set(e,r),this}classNameForFontAlias(e){return this._fontCssClassesByAlias.get(e)||e}setDefaultFontSetClass(...e){return this._defaultFontSetClass=e,this}getDefaultFontSetClass(){return this._defaultFontSetClass??=lL(this._document),this._defaultFontSetClass}getSvgIconFromUrl(e){let r=this._sanitizer.sanitize(Se.RESOURCE_URL,e);if(!r)throw RD(e);let i=this._cachedIconsByUrl.get(r);return i?G(nm(i)):this._loadSvgIconFromConfig(new Br(e,null)).pipe(ht(o=>this._cachedIconsByUrl.set(r,o)),ce(o=>nm(o)))}getNamedSvgIcon(e,r=""){let i=FD(r,e),o=this._svgIconConfigs.get(i);if(o)return this._getSvgFromConfig(o);if(o=this._getIconConfigFromResolvers(r,e),o)return this._svgIconConfigs.set(i,o),this._getSvgFromConfig(o);let a=this._iconSetConfigs.get(r);return a?this._getSvgFromIconSetConfigs(e,a):Qa(AD(i))}ngOnDestroy(){this._resolvers=[],this._svgIconConfigs.clear(),this._iconSetConfigs.clear(),this._cachedIconsByUrl.clear()}_getSvgFromConfig(e){return e.svgText?G(nm(this._svgElementFromConfig(e))):this._loadSvgIconFromConfig(e).pipe(ce(r=>nm(r)))}_getSvgFromIconSetConfigs(e,r){let i=this._extractIconWithNameFromAnySet(e,r);if(i)return G(i);let o=r.filter(a=>!a.svgText).map(a=>this._loadSvgIconSetFromConfig(a).pipe(mr(s=>{let c=`Loading icon set URL: ${this._sanitizer.sanitize(Se.RESOURCE_URL,a.url)} failed: ${s.message}`;return this._errorHandler.handleError(new Error(c)),G(null)})));return es(o).pipe(ce(()=>{let a=this._extractIconWithNameFromAnySet(e,r);if(!a)throw AD(e);return a}))}_extractIconWithNameFromAnySet(e,r){for(let i=r.length-1;i>=0;i--){let o=r[i];if(o.svgText&&o.svgText.toString().indexOf(e)>-1){let a=this._svgElementFromConfig(o),s=this._extractSvgIconFromSet(a,e,o.options);if(s)return s}}return null}_loadSvgIconFromConfig(e){return this._fetchIcon(e).pipe(ht(r=>e.svgText=r),ce(()=>this._svgElementFromConfig(e)))}_loadSvgIconSetFromConfig(e){return e.svgText?G(null):this._fetchIcon(e).pipe(ht(r=>e.svgText=r))}_extractSvgIconFromSet(e,r,i){let o=e.querySelector(`[id="${r}"]`);if(!o)return null;let a=o.cloneNode(!0);if(a.removeAttribute("id"),a.nodeName.toLowerCase()==="svg")return this._setSvgAttributes(a,i);if(a.nodeName.toLowerCase()==="symbol")return this._setSvgAttributes(this._toSvgElement(a),i);let s=this._svgElementFromString(mo("<svg></svg>"));return s.appendChild(a),this._setSvgAttributes(s,i)}_svgElementFromString(e){let r=this._document.createElement("DIV");r.innerHTML=e;let i=r.querySelector("svg");if(!i)throw Error("<svg> tag not found");return i}_toSvgElement(e){let r=this._svgElementFromString(mo("<svg></svg>")),i=e.attributes;for(let o=0;o<i.length;o++){let{name:a,value:s}=i[o],l=a.toLowerCase();l!=="id"&&!l.startsWith("on")&&r.setAttribute(a,s)}for(let o=0;o<e.childNodes.length;o++)e.childNodes[o].nodeType===this._document.ELEMENT_NODE&&r.appendChild(e.childNodes[o].cloneNode(!0));return r}_setSvgAttributes(e,r){return e.setAttribute("fit",""),e.setAttribute("height","100%"),e.setAttribute("width","100%"),e.setAttribute("preserveAspectRatio","xMidYMid meet"),e.setAttribute("focusable","false"),r&&r.viewBox&&e.setAttribute("viewBox",r.viewBox),e}_fetchIcon(e){let{url:r,options:i}=e,o=i?.withCredentials??!1;if(!this._httpClient)throw aL();if(r==null)throw Error(`Cannot fetch icon from URL "${r}".`);let a=this._sanitizer.sanitize(Se.RESOURCE_URL,r);if(!a)throw RD(r);let s=this._inProgressUrlFetches.get(a);if(s)return s;let l=this._httpClient.get(a,{responseType:"text",withCredentials:o}).pipe(ce(c=>mo(c)),Ai(()=>this._inProgressUrlFetches.delete(a)),ts());return this._inProgressUrlFetches.set(a,l),l}_addSvgIconConfig(e,r,i){return this._svgIconConfigs.set(FD(e,r),i),this}_addSvgIconSetConfig(e,r){let i=this._iconSetConfigs.get(e);return i?i.push(r):this._iconSetConfigs.set(e,[r]),this}_svgElementFromConfig(e){if(!e.svgElement){let r=this._svgElementFromString(e.svgText);this._setSvgAttributes(r,e.options),e.svgElement=r}return e.svgElement}_getIconConfigFromResolvers(e,r){for(let i=0;i<this._resolvers.length;i++){let o=this._resolvers[i](r,e);if(o)return sL(o)?new Br(o.url,null,o.options):new Br(o,null)}}static \u0275fac=function(r){return new(r||t)(P(da,8),P(cl),P(K,8),P(jt))};static \u0275prov=re({token:t,factory:t.\u0275fac,providedIn:"root"})}return t})();function nm(t){return t.cloneNode(!0)}function FD(t,n){return t+":"+n}function sL(t){return!!(t.url&&t.options)}function lL(t){let n=null,e=!1;return t.fonts&&typeof t.fonts.forEach=="function"&&t.fonts.forEach(r=>{let i=r.family.replace(/['"]/g,"").trim().toLowerCase();(i==="material icons"||i.startsWith("material icons "))&&(e=!0),i.startsWith("material symbols rounded")?n="rounded":i.startsWith("material symbols sharp")?n="sharp":i.startsWith("material symbols")&&(n="outlined")}),[n&&!e?`material-symbols-${n}`:"material-icons","mat-ligature-font"]}var cL=new v("MAT_ICON_DEFAULT_OPTIONS"),dL=new v("mat-icon-location",{providedIn:"root",factory:()=>{let t=f(K),n=t?t.location:null;return{getPathname:()=>n?n.pathname+n.search:""}}}),LD=["clip-path","color-profile","src","cursor","fill","filter","marker","marker-start","marker-mid","marker-end","mask","stroke"],uL=LD.map(t=>`[${t}]`).join(", "),fL=/^url\(['"]?#(.*?)['"]?\)$/,VD=(()=>{class t{_elementRef=f(V);_iconRegistry=f(PD);_location=f(dL);_errorHandler=f(jt);_defaultColor;get color(){return this._color||this._defaultColor}set color(e){this._color=e}_color;inline=!1;get svgIcon(){return this._svgIcon}set svgIcon(e){e!==this._svgIcon&&(e?this._updateSvgIcon(e):this._svgIcon&&this._clearSvgElement(),this._svgIcon=e)}_svgIcon;get fontSet(){return this._fontSet}set fontSet(e){let r=this._cleanupFontValue(e);r!==this._fontSet&&(this._fontSet=r,this._updateFontIconClasses())}_fontSet;get fontIcon(){return this._fontIcon}set fontIcon(e){let r=this._cleanupFontValue(e);r!==this._fontIcon&&(this._fontIcon=r,this._updateFontIconClasses())}_fontIcon;_previousFontSetClass=[];_previousFontIconClass;_svgName=null;_svgNamespace=null;_previousPath;_elementsWithExternalReferences;_currentIconFetch=be.EMPTY;constructor(){let e=f(new Sn("aria-hidden"),{optional:!0}),r=f(cL,{optional:!0});r&&(r.color&&(this.color=this._defaultColor=r.color),r.fontSet&&(this.fontSet=r.fontSet)),e||this._elementRef.nativeElement.setAttribute("aria-hidden","true")}_splitIconName(e){if(!e)return["",""];let r=e.split(":");switch(r.length){case 1:return["",r[0]];case 2:return r;default:throw Error(`Invalid icon name: "${e}"`)}}ngOnInit(){this._updateFontIconClasses()}ngAfterViewChecked(){let e=this._elementsWithExternalReferences;if(e&&e.size){let r=this._location.getPathname();r!==this._previousPath&&(this._previousPath=r,this._prependPathToReferences(r))}}ngOnDestroy(){this._currentIconFetch.unsubscribe(),this._elementsWithExternalReferences&&this._elementsWithExternalReferences.clear()}_usingFontIcon(){return!this.svgIcon}_setSvgElement(e){this._clearSvgElement();let r=this._location.getPathname();this._previousPath=r,this._cacheChildrenWithExternalReferences(e),this._prependPathToReferences(r),this._elementRef.nativeElement.appendChild(e)}_clearSvgElement(){let e=this._elementRef.nativeElement,r=e.childNodes.length;for(this._elementsWithExternalReferences&&this._elementsWithExternalReferences.clear();r--;){let i=e.childNodes[r];(i.nodeType!==1||i.nodeName.toLowerCase()==="svg")&&i.remove()}}_updateFontIconClasses(){if(!this._usingFontIcon())return;let e=this._elementRef.nativeElement,r=(this.fontSet?this._iconRegistry.classNameForFontAlias(this.fontSet).split(/ +/):this._iconRegistry.getDefaultFontSetClass()).filter(i=>i.length>0);this._previousFontSetClass.forEach(i=>e.classList.remove(i)),r.forEach(i=>e.classList.add(i)),this._previousFontSetClass=r,this.fontIcon!==this._previousFontIconClass&&!r.includes("mat-ligature-font")&&(this._previousFontIconClass&&e.classList.remove(this._previousFontIconClass),this.fontIcon&&e.classList.add(this.fontIcon),this._previousFontIconClass=this.fontIcon)}_cleanupFontValue(e){return typeof e=="string"?e.trim().split(" ")[0]:e}_prependPathToReferences(e){let r=this._elementsWithExternalReferences,i=e.startsWith("//")?`/.${e}`:e;r&&r.forEach((o,a)=>{o.forEach(s=>{a.setAttribute(s.name,`url('${i}#${s.value}')`)})})}_cacheChildrenWithExternalReferences(e){let r=e.querySelectorAll(uL),i=this._elementsWithExternalReferences=this._elementsWithExternalReferences||new Map;for(let o=0;o<r.length;o++)LD.forEach(a=>{let s=r[o],l=s.getAttribute(a),c=l?l.match(fL):null;if(c){let d=i.get(s);d||(d=[],i.set(s,d)),d.push({name:a,value:c[1]})}})}_updateSvgIcon(e){if(this._svgNamespace=null,this._svgName=null,this._currentIconFetch.unsubscribe(),e){let[r,i]=this._splitIconName(e);r&&(this._svgNamespace=r),i&&(this._svgName=i),this._currentIconFetch=this._iconRegistry.getNamedSvgIcon(i,r).pipe(Wt(1)).subscribe(o=>this._setSvgElement(o),o=>{let a=`Error retrieving icon ${r}:${i}! ${o.message}`;this._errorHandler.handleError(new Error(a))})}}static \u0275fac=function(r){return new(r||t)};static \u0275cmp=(function(){return k({type:t,selectors:[["mat-icon"]],hostAttrs:["role","img",1,"mat-icon","notranslate"],hostVars:10,hostBindings:function(i,o){i&2&&(ve("data-mat-icon-type",o._usingFontIcon()?"font":"svg")("data-mat-icon-name",o._svgName||o.fontIcon)("data-mat-icon-namespace",o._svgNamespace||o.fontSet)("fontIcon",o._usingFontIcon()?o.fontIcon:null),Yt(o.color?"mat-"+o.color:""),ie("mat-icon-inline",o.inline)("mat-icon-no-color",o.color!=="primary"&&o.color!=="accent"&&o.color!=="warn"))},inputs:{color:"color",inline:[2,"inline","inline",T],svgIcon:"svgIcon",fontSet:"fontSet",fontIcon:"fontIcon"},exportAs:["matIcon"],ngContentSelectors:["*"],decls:1,vars:0,template:function(i,o){i&1&&(De(),q(0))},styles:[`mat-icon, mat-icon.mat-primary, mat-icon.mat-accent, mat-icon.mat-warn {
  color: var(--%NS%mat-icon-color, inherit);
}

.mat-icon {
  -webkit-user-select: none;
  user-select: none;
  background-repeat: no-repeat;
  display: inline-block;
  fill: currentColor;
  height: 24px;
  width: 24px;
  overflow: hidden;
}
.mat-icon.mat-icon-inline {
  font-size: inherit;
  height: inherit;
  line-height: inherit;
  width: inherit;
}
.mat-icon.mat-ligature-font[fontIcon]::before {
  content: attr(fontIcon);
}

[dir=rtl] .mat-icon-rtl-mirror {
  transform: scale(-1, 1);
}

.mat-form-field:not(.mat-form-field-appearance-legacy) .mat-form-field-prefix .mat-icon,
.mat-form-field:not(.mat-form-field-appearance-legacy) .mat-form-field-suffix .mat-icon {
  display: block;
}
.mat-form-field:not(.mat-form-field-appearance-legacy) .mat-form-field-prefix .mat-icon-button .mat-icon,
.mat-form-field:not(.mat-form-field-appearance-legacy) .mat-form-field-suffix .mat-icon-button .mat-icon {
  margin: auto;
}
`],encapsulation:2})})()}return t})(),jD=(()=>{class t{static \u0275fac=function(r){return new(r||t)};static \u0275mod=j({type:t});static \u0275inj=L({imports:[xe]})}return t})();var rm=class t{userEmail=new rt("");constructor(){}login(n){this.userEmail.next(n)}logout(){this.userEmail.next("")}checkLoggedIn(){return this.userEmail.asObservable()}static \u0275fac=function(e){return new(e||t)};static \u0275prov=re({token:t,factory:t.\u0275fac,providedIn:"root"})};function hL(t,n){if(t&1){let e=qt();iu(0),b(1,"span",12),x(2),h(),b(3,"button",13),ge("click",function(){qe(e);let i=z();return Ye(i.onLogout())}),b(4,"mat-icon"),x(5,"logout"),h(),x(6," LOG OUT "),h(),ou()}if(t&2){let e=n.ngIf;_(2),Bt(e)}}function gL(t,n){if(t&1){let e=qt();b(0,"button",13),ge("click",function(){qe(e);let i=z();return Ye(i.onLogin())}),b(1,"mat-icon"),x(2,"login"),h(),x(3," LOG IN "),h()}}var im=class t{constructor(n){this.authService=n;this.userEmail$=this.authService.checkLoggedIn()}authService;userEmail$;onLogin(){this.authService.login("kayttaja@esimerkki.fi")}onLogout(){this.authService.logout()}static \u0275fac=function(e){return new(e||t)(R(rm))};static \u0275cmp=k({type:t,selectors:[["app-toolbar"]],decls:35,vars:4,consts:[["loginBtn",""],["color","primary",1,"main-toolbar"],[1,"app-title"],[1,"me-2"],[1,"spacer"],["mat-button","","routerLink","/hello","routerLinkActive","active-link"],["mat-button","","routerLink","/calculator","routerLinkActive","active-link"],["mat-button","","routerLink","/feedback","routerLinkActive","active-link"],["mat-button","","routerLink","/registration","routerLinkActive","active-link"],["mat-button","","routerLink","/reactive-registration","routerLinkActive","active-link"],["mat-button","","routerLink","/disney","routerLinkActive","active-link"],[4,"ngIf","ngIfElse"],[1,"mx-2"],["mat-button","",3,"click"]],template:function(e,r){if(e&1&&(b(0,"mat-toolbar",1)(1,"span",2)(2,"mat-icon",3),x(3,"widgets"),h(),x(4," Angular Sovellus "),h(),ye(5,"span",4),b(6,"nav")(7,"a",5)(8,"mat-icon"),x(9,"info"),h(),x(10," Hello "),h(),b(11,"a",6)(12,"mat-icon"),x(13,"calculate"),h(),x(14," Laskin "),h(),b(15,"a",7)(16,"mat-icon"),x(17,"rate_review"),h(),x(18," Palaute "),h(),b(19,"a",8)(20,"mat-icon"),x(21,"person_add"),h(),x(22," Rekister\xF6idy "),h(),b(23,"a",9)(24,"mat-icon"),x(25,"dynamic_form"),h(),x(26," Reaktiivinen "),h(),b(27,"a",10)(28,"mat-icon"),x(29,"castle"),h(),x(30," Disney "),h(),cn(31,hL,7,1,"ng-container",11),to(32,"async"),cn(33,gL,4,0,"ng-template",null,0,qs),h()()),e&2){let i=mt(34);_(31),he("ngIf",ug(32,2,r.userEmail$))("ngIfElse",i)}},dependencies:[Jt,Sg,wa,yb,TD,ND,sr,ar,jD,VD,Dg],styles:[".main-toolbar[_ngcontent-%COMP%]{display:flex;justify-content:space-between}.spacer[_ngcontent-%COMP%]{flex:1 1 auto}.app-title[_ngcontent-%COMP%]{display:flex;align-items:center;font-weight:700}.active-link[_ngcontent-%COMP%]{background-color:#fff3;border-radius:4px}"]})};var om=class t{title="tehtava-projekti";static \u0275fac=function(e){return new(e||t)};static \u0275cmp=k({type:t,selectors:[["app-root"]],decls:2,vars:0,template:function(e,r){e&1&&ye(0,"app-toolbar")(1,"router-outlet")},dependencies:[El,im],encapsulation:2})};Lg(om,kD).catch(t=>console.error(t));
