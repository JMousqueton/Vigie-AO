/* Passkeys (WebAuthn) — inscription depuis le profil, connexion depuis la page de login.
   Les textes affichés viennent des attributs data-msg-* (traduits côté serveur). */
(function () {
  'use strict';

  function b64uToBuf(s) {
    s = s.replace(/-/g, '+').replace(/_/g, '/');
    while (s.length % 4) s += '=';
    var bin = atob(s), buf = new Uint8Array(bin.length);
    for (var i = 0; i < bin.length; i++) buf[i] = bin.charCodeAt(i);
    return buf.buffer;
  }

  function bufToB64u(buf) {
    var bytes = new Uint8Array(buf), bin = '';
    for (var i = 0; i < bytes.length; i++) bin += String.fromCharCode(bytes[i]);
    return btoa(bin).replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/, '');
  }

  function csrfToken() {
    var m = document.querySelector('meta[name="csrf-token"]');
    return m ? m.content : '';
  }

  function post(url, body) {
    return fetch(url, {
      method: 'POST',
      credentials: 'same-origin',
      headers: {'Content-Type': 'application/json', 'X-CSRFToken': csrfToken()},
      body: JSON.stringify(body || {})
    }).then(function (r) {
      return r.json().catch(function () { return {}; }).then(function (data) {
        if (!r.ok) throw new Error(data.error || r.statusText);
        return data;
      });
    });
  }

  function msg(btn, key) { return btn.getAttribute('data-msg-' + key) || ''; }

  function showError(btn, err) {
    // NotAllowedError = annulé par l'utilisateur ou délai dépassé
    var text = (err && err.name === 'NotAllowedError') ? msg(btn, 'cancelled') : (err && err.message) || msg(btn, 'failed');
    var box = document.getElementById(btn.getAttribute('data-error-target'));
    if (box) { box.textContent = text; box.hidden = false; } else { alert(text); }
  }

  function busy(btn, on) { btn.disabled = on; btn.classList.toggle('is-loading', on); }

  // ── création ────────────────────────────────────────────────────────────
  function register(btn) {
    var nameInput = document.getElementById('passkeyName');
    busy(btn, true);
    return post('/passkeys/register/options').then(function (opts) {
      opts.challenge = b64uToBuf(opts.challenge);
      opts.user.id = b64uToBuf(opts.user.id);
      (opts.excludeCredentials || []).forEach(function (c) { c.id = b64uToBuf(c.id); });
      return navigator.credentials.create({publicKey: opts});
    }).then(function (cred) {
      return post('/passkeys/register/verify', {
        name: nameInput ? nameInput.value : '',
        credential: {
          id: cred.id,
          rawId: bufToB64u(cred.rawId),
          type: cred.type,
          authenticatorAttachment: cred.authenticatorAttachment || null,
          clientExtensionResults: cred.getClientExtensionResults(),
          response: {
            clientDataJSON: bufToB64u(cred.response.clientDataJSON),
            attestationObject: bufToB64u(cred.response.attestationObject),
            transports: cred.response.getTransports ? cred.response.getTransports() : []
          }
        }
      });
    }).then(function () { window.location.reload(); })
      .catch(function (e) { busy(btn, false); showError(btn, e); });
  }

  // ── connexion ───────────────────────────────────────────────────────────
  function login(btn) {
    busy(btn, true);
    return post('/passkeys/login/options').then(function (opts) {
      opts.challenge = b64uToBuf(opts.challenge);
      (opts.allowCredentials || []).forEach(function (c) { c.id = b64uToBuf(c.id); });
      return navigator.credentials.get({publicKey: opts});
    }).then(function (cred) {
      var remember = document.getElementById('remember');
      return post('/passkeys/login/verify', {
        remember: !!(remember && remember.checked),
        next: new URLSearchParams(window.location.search).get('next'),
        credential: {
          id: cred.id,
          rawId: bufToB64u(cred.rawId),
          type: cred.type,
          authenticatorAttachment: cred.authenticatorAttachment || null,
          clientExtensionResults: cred.getClientExtensionResults(),
          response: {
            clientDataJSON: bufToB64u(cred.response.clientDataJSON),
            authenticatorData: bufToB64u(cred.response.authenticatorData),
            signature: bufToB64u(cred.response.signature),
            userHandle: cred.response.userHandle ? bufToB64u(cred.response.userHandle) : null
          }
        }
      });
    }).then(function (data) { window.location.href = data.redirect || '/'; })
      .catch(function (e) { busy(btn, false); showError(btn, e); });
  }

  document.addEventListener('DOMContentLoaded', function () {
    var supported = !!(window.PublicKeyCredential && navigator.credentials);
    document.querySelectorAll('[data-passkey-action]').forEach(function (btn) {
      if (!supported) {
        // Navigateur sans WebAuthn : on masque l'action
        var wrap = btn.closest('[data-passkey-wrap]') || btn;
        wrap.hidden = true;
        return;
      }
      btn.addEventListener('click', function () {
        var err = document.getElementById(btn.getAttribute('data-error-target'));
        if (err) err.hidden = true;
        return btn.getAttribute('data-passkey-action') === 'register' ? register(btn) : login(btn);
      });
    });
  });
})();
