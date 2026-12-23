(function () {
  "use strict";

  const SESSION_KEY = "opspilot_session_v1";
  let session = loadSession();
  let incidents = [];
  let runbooks = [];
  let selectedIncidentId = null;

  function loadSession() {
    try {
      const raw = sessionStorage.getItem(SESSION_KEY);
      return raw ? JSON.parse(raw) : null;
    } catch (_e) {
      return null;
    }
  }

  function saveSession(data) {
    session = data;
    if (data) {
      sessionStorage.setItem(SESSION_KEY, JSON.stringify(data));
    } else {
      sessionStorage.removeItem(SESSION_KEY);
    }
  }

  function setBanner(message, tone) {
    const el = document.getElementById("statusBanner");
    if (!message) {
      el.classList.add("hidden");
      el.textContent = "";
      return;
    }
    el.textContent = message;
    el.className = "banner" + (tone ? " " + tone : "");
  }

  function clearChildren(node) {
    while (node.firstChild) {
      node.removeChild(node.firstChild);
    }
  }

  function clearTenantDomState() {
    selectedIncidentId = null;
    incidents = [];
    runbooks = [];
    updateKpis();

    clearChildren(document.getElementById("incidentsBody"));
    clearChildren(document.getElementById("runbooksBody"));
    clearChildren(document.getElementById("lifecycleButtons"));
    clearChildren(document.getElementById("rcaContainer"));
    clearChildren(document.getElementById("evidencesContainer"));

    document.getElementById("detailFingerprint").textContent = "";
    document.getElementById("detailIds").textContent = "";
    document.getElementById("detailContent").classList.add("hidden");
    document.getElementById("detailPlaceholder").classList.remove("hidden");
    document.getElementById("incidentsEmpty").classList.add("hidden");
    document.getElementById("runbooksEmpty").classList.add("hidden");

    document.getElementById("navIncidents").classList.add("active");
    document.getElementById("navRunbooks").classList.remove("active");
    document.getElementById("viewIncidents").classList.remove("hidden");
    document.getElementById("viewRunbooks").classList.add("hidden");

    document.getElementById("loginForm").reset();
    document.getElementById("registerForm").reset();
    document.getElementById("runbookMdForm").reset();
    document.getElementById("runbookPdfForm").reset();
  }

  async function pollForRca(incidentId, maxAttempts, intervalMs) {
    const tries = maxAttempts || 10;
    const wait = intervalMs || 2000;
    for (let i = 0; i < tries; i++) {
      await new Promise((r) => setTimeout(r, wait));
      if (!session || selectedIncidentId !== incidentId) return;
      try {
        const detail = await apiFetch(
          "/incidents/" + encodeURIComponent(incidentId)
        );
        if (detail.ai_rca_summary) {
          renderIncidentDetail(detail);
          await loadIncidents();
          setBanner("AI Kök Neden Raporu (Gemini + Runbook RAG) hazır!", "ok");
          return;
        }
      } catch (_e) {
        return;
      }
    }
  }

  function updateKpis() {
    const openCount = incidents.filter(
      (i) => i.status !== "resolved" && i.status !== "closed"
    ).length;
    const rcaCount = incidents.filter((i) => Boolean(i.ai_rca_summary)).length;
    document.getElementById("kpiTotalIncidents").textContent = String(incidents.length);
    document.getElementById("kpiOpenIncidents").textContent = String(openCount);
    document.getElementById("kpiRcaReady").textContent = String(rcaCount);
    document.getElementById("kpiRunbooks").textContent = String(runbooks.length);
  }

  async function apiFetch(path, options) {
    const opts = Object.assign({ method: "GET", headers: {} }, options || {});
    if (session && session.access_token) {
      opts.headers["Authorization"] = "Bearer " + session.access_token;
    }
    if (opts.body && !opts.headers["Content-Type"]) {
      opts.headers["Content-Type"] = "application/json";
    }
    const resp = await fetch(path, opts);
    let data = null;
    const ct = resp.headers.get("content-type") || "";
    if (ct.includes("application/json")) {
      data = await resp.json();
    } else if (resp.status !== 204) {
      data = await resp.text();
    }
    if (!resp.ok) {
      const detail =
        data && data.detail ? String(data.detail) : "HTTP " + resp.status;
      const err = new Error(detail);
      err.status = resp.status;
      throw err;
    }
    return data;
  }

  async function refreshHealth() {
    const setDot = (id, state) => {
      const dot = document.getElementById(id);
      dot.className = "dot " + (state === "ok" ? "ok" : "err");
    };
    try {
      const resp = await fetch("/health/ready");
      const data = await resp.json();
      const checks = (data && data.checks) || {};
      setDot("dotDb", checks.database);
      setDot("dotRedis", checks.redis);
      setDot("dotKafka", checks.kafka);
    } catch (_e) {
      setDot("dotDb", "err");
      setDot("dotRedis", "err");
      setDot("dotKafka", "err");
    }
  }

  function renderAuthState() {
    const authSec = document.getElementById("authSection");
    const appSec = document.getElementById("appSection");
    if (!session) {
      authSec.classList.remove("hidden");
      appSec.classList.add("hidden");
      return;
    }
    authSec.classList.add("hidden");
    appSec.classList.remove("hidden");
    document.getElementById("sessionSummary").textContent =
      "Oturum Rolü: " + session.role + " | Kullanıcı: " + session.user_id;
    document.getElementById("tenantMeta").textContent =
      "Kiracı (org_id): " + session.org_id;
    refreshAll();
  }

  async function refreshAll() {
    await Promise.all([loadIncidents(), loadRunbooks(), refreshHealth()]);
  }

  async function loadIncidents() {
    if (!session) return;
    try {
      incidents = await apiFetch("/incidents?limit=50");
      updateKpis();
      const tbody = document.getElementById("incidentsBody");
      clearChildren(tbody);
      const empty = document.getElementById("incidentsEmpty");
      if (!incidents.length) {
        empty.classList.remove("hidden");
        return;
      }
      empty.classList.add("hidden");

      incidents.forEach((inc) => {
        const tr = document.createElement("tr");
        tr.className =
          "clickable" + (inc.id === selectedIncidentId ? " selected" : "");
        tr.addEventListener("click", () => selectIncident(inc.id));

        const tdFp = document.createElement("td");
        tdFp.className = "mono";
        tdFp.textContent = inc.fingerprint;

        const tdSev = document.createElement("td");
        const sevBadge = document.createElement("span");
        const sevClass =
          inc.severity === "SEV-1"
            ? "badge-sev1"
            : inc.severity === "SEV-2"
              ? "badge-sev2"
              : "";
        sevBadge.className = "badge " + sevClass;
        sevBadge.textContent = inc.severity;
        tdSev.appendChild(sevBadge);

        const tdStatus = document.createElement("td");
        const stBadge = document.createElement("span");
        stBadge.className = "badge";
        stBadge.textContent = inc.status;
        tdStatus.appendChild(stBadge);

        const tdRca = document.createElement("td");
        const rcaBadge = document.createElement("span");
        rcaBadge.className = "badge" + (inc.ai_rca_summary ? " badge-ok" : "");
        rcaBadge.textContent = inc.ai_rca_summary ? "Hazır" : "Bekliyor";
        tdRca.appendChild(rcaBadge);

        tr.appendChild(tdFp);
        tr.appendChild(tdSev);
        tr.appendChild(tdStatus);
        tr.appendChild(tdRca);
        tbody.appendChild(tr);
      });
    } catch (err) {
      if (err.status === 401) {
        saveSession(null);
        clearTenantDomState();
        renderAuthState();
      }
      setBanner("Olaylar yüklenemedi: " + err.message, "err");
    }
  }

  async function selectIncident(incidentId) {
    selectedIncidentId = incidentId;
    document.getElementById("detailPlaceholder").classList.add("hidden");
    document.getElementById("detailContent").classList.remove("hidden");
    try {
      const detail = await apiFetch(
        "/incidents/" + encodeURIComponent(incidentId)
      );
      renderIncidentDetail(detail);
      loadIncidents();
    } catch (err) {
      setBanner("Olay detayı alınamadı: " + err.message, "err");
    }
  }

  function renderIncidentDetail(detail) {
    document.getElementById("detailFingerprint").textContent =
      detail.fingerprint + " (" + detail.severity + " / " + detail.status + ")";
    document.getElementById("detailIds").textContent =
      "Incident ID: " + detail.id + " | Kanıt Sayısı: " + detail.evidences.length;

    const lifeBox = document.getElementById("lifecycleButtons");
    clearChildren(lifeBox);
    const transitions = {
      open: ["investigating", "mitigated", "resolved", "closed"],
      investigating: ["mitigated", "resolved", "closed"],
      mitigated: ["investigating", "resolved", "closed"],
      resolved: ["closed", "investigating"],
      closed: [],
    };
    (transitions[detail.status] || []).forEach((nextStatus) => {
      const btn = document.createElement("button");
      btn.type = "button";
      btn.className = "btn btn-sm";
      btn.textContent = "Durum -> " + nextStatus;
      btn.addEventListener("click", async () => {
        try {
          await apiFetch("/incidents/" + encodeURIComponent(detail.id), {
            method: "PATCH",
            body: JSON.stringify({ status: nextStatus }),
          });
          setBanner("Olay durumu güncellendi: " + nextStatus, "ok");
          await selectIncident(detail.id);
        } catch (err) {
          setBanner("Durum geçişi başarısız: " + err.message, "err");
        }
      });
      lifeBox.appendChild(btn);
    });

    const rcaBox = document.getElementById("rcaContainer");
    clearChildren(rcaBox);
    if (!detail.ai_rca_summary) {
      const emptyRca = document.createElement("div");
      emptyRca.className = "empty-state";
      emptyRca.textContent =
        "Henüz AI RCA üretilmedi. Sağ üstteki 'AI RCA Başlat' butonuna basın.";
      rcaBox.appendChild(emptyRca);
    } else {
      try {
        const parsed = JSON.parse(detail.ai_rca_summary);
        const card = document.createElement("div");
        card.className = "rca-card";

        const causeP = document.createElement("p");
        const causeLabel = document.createElement("strong");
        causeLabel.textContent = "Kök Neden: ";
        causeP.appendChild(causeLabel);
        causeP.appendChild(document.createTextNode(parsed["kök_neden"] || ""));
        card.appendChild(causeP);

        const pct = Math.max(
          0,
          Math.min(100, Math.round((Number(parsed["güven_skoru"]) || 0) * 100))
        );
        const confRow = document.createElement("div");
        confRow.className = "confidence-row";
        const confText = document.createElement("span");
        confText.className = "badge badge-ok";
        confText.textContent = "Güven %" + pct;
        const prog = document.createElement("progress");
        prog.className = "confidence-progress";
        prog.max = 100;
        prog.value = pct;
        confRow.appendChild(confText);
        confRow.appendChild(prog);
        card.appendChild(confRow);

        const ol = document.createElement("ol");
        ol.className = "steps";
        (parsed["çözüm_adımları"] || []).forEach((step) => {
          const li = document.createElement("li");
          li.textContent = String(step);
          ol.appendChild(li);
        });
        card.appendChild(ol);

        const rbRefs = parsed["referans_runbook_idleri"] || [];
        const incRefs = parsed["referans_olay_idleri"] || [];
        if (rbRefs.length || incRefs.length) {
          const refsWrap = document.createElement("div");
          refsWrap.className = "ref-list";
          rbRefs.forEach((id) => {
            const b = document.createElement("span");
            b.className = "badge";
            b.textContent = "Runbook: " + id;
            refsWrap.appendChild(b);
          });
          incRefs.forEach((id) => {
            const b = document.createElement("span");
            b.className = "badge";
            b.textContent = "Geçmiş Olay: " + id;
            refsWrap.appendChild(b);
          });
          card.appendChild(refsWrap);
        }

        rcaBox.appendChild(card);
      } catch (_e) {
        const pre = document.createElement("pre");
        pre.className = "evidence-pre";
        pre.textContent = detail.ai_rca_summary;
        rcaBox.appendChild(pre);
      }
    }

    const evBox = document.getElementById("evidencesContainer");
    clearChildren(evBox);
    detail.evidences.forEach((ev, idx) => {
      const pre = document.createElement("pre");
      pre.className = "evidence-pre";
      pre.textContent =
        "#" +
        (idx + 1) +
        " [" +
        ev.source_type +
        "] " +
        JSON.stringify(ev.content, null, 2);
      evBox.appendChild(pre);
    });
  }

  async function loadRunbooks() {
    if (!session) return;
    try {
      runbooks = await apiFetch("/runbooks?limit=50");
      updateKpis();
      const tbody = document.getElementById("runbooksBody");
      clearChildren(tbody);
      const empty = document.getElementById("runbooksEmpty");
      if (!runbooks.length) {
        empty.classList.remove("hidden");
        return;
      }
      empty.classList.add("hidden");

      runbooks.forEach((rb) => {
        const tr = document.createElement("tr");
        const tdTitle = document.createElement("td");
        tdTitle.textContent = rb.title;

        const tdType = document.createElement("td");
        const b = document.createElement("span");
        b.className = "badge";
        b.textContent = rb.source_type;
        tdType.appendChild(b);

        const tdChunks = document.createElement("td");
        tdChunks.className = "mono";
        tdChunks.textContent = String(rb.chunk_count);

        const tdAct = document.createElement("td");
        const delBtn = document.createElement("button");
        delBtn.type = "button";
        delBtn.className = "btn btn-danger btn-sm";
        delBtn.textContent = "Sil";
        delBtn.addEventListener("click", async () => {
          try {
            await apiFetch("/runbooks/" + encodeURIComponent(rb.id), {
              method: "DELETE",
            });
            setBanner("Runbook silindi: " + rb.title, "ok");
            await loadRunbooks();
          } catch (err) {
            setBanner("Runbook silinemedi: " + err.message, "err");
          }
        });
        tdAct.appendChild(delBtn);

        tr.appendChild(tdTitle);
        tr.appendChild(tdType);
        tr.appendChild(tdChunks);
        tr.appendChild(tdAct);
        tbody.appendChild(tr);
      });
    } catch (err) {
      setBanner("Runbook listesi alınamadı: " + err.message, "err");
    }
  }

  async function simulateBadDeployment() {
    const btn = document.getElementById("btnSimulate");
    btn.disabled = true;
    try {
      setBanner("1/4 Servis hazırlanıyor (checkout-api)...", "");
      const services = await apiFetch("/services");
      let svc = services.find((s) => s.name === "checkout-api");
      if (!svc) {
        svc = await apiFetch("/services", {
          method: "POST",
          body: JSON.stringify({
            name: "checkout-api",
            environment: "production",
            owner: "sre-demo-team",
          }),
        });
      }

      setBanner(
        "2/4 PostgreSQL Connection Pool Runbook pgvector'e indeksleniyor...",
        ""
      );
      await apiFetch("/runbooks", {
        method: "POST",
        body: JSON.stringify({
          title: "Checkout DB Pool Exhaustion Runbook",
          source_type: "markdown",
          service_id: svc.id,
          content:
            "# Checkout API DB Pool Exhaustion\n" +
            "Symptom: QueuePool limit of size 5 overflow 10 reached after release.\n" +
            "Action 1: Inspect pg_stat_activity for idle in transaction locks.\n" +
            "Action 2: Roll back checkout-api deployment or raise SQLAlchemy pool_size.\n" +
            "Action 3: Verify /health/ready latency returns below 200ms.",
        }),
      });

      const tag = Math.random().toString(36).slice(2, 8);
      const fp = "checkout-db-pool-exhausted-" + tag;
      setBanner(
        "3/4 Event Hubs'a 5 eşzamanlı duplicate hata patlaması gönderiliyor (" +
          fp +
          ")...",
        ""
      );

      const burst = [];
      for (let i = 1; i <= 5; i++) {
        burst.push(
          apiFetch("/telemetry/events", {
            method: "POST",
            body: JSON.stringify({
              tenant_id: session.org_id,
              service_id: svc.id,
              type: "ERROR",
              fingerprint: fp,
              payload: {
                release: "v2.14.0-bad",
                attempt: i,
                error:
                  "QueuePool limit of size 5 overflow 10 reached, connection timed out",
                latency_ms: 4800 + i * 110,
              },
            }),
          })
        );
      }
      await Promise.all(burst);

      setBanner(
        "4/4 Incident worker deduplication bekleniyor ve AI RCA tetikleniyor...",
        ""
      );
      let found = null;
      for (let tries = 0; tries < 10; tries++) {
        await new Promise((r) => setTimeout(r, 1200));
        const list = await apiFetch("/incidents?limit=50");
        found = list.find((item) => item.fingerprint === fp);
        if (found) break;
      }

      await loadRunbooks();
      if (!found) {
        setBanner(
          "Olaylar kuyruğa alındı; worker işlediğinde 'Yenile' butonuyla görebilirsiniz.",
          "ok"
        );
        return;
      }

      await selectIncident(found.id);
      try {
        await apiFetch("/incidents/" + encodeURIComponent(found.id) + "/analyze", {
          method: "POST",
        });
        setBanner(
          "Demo hazır! 5 duplicate olay 1 Incident altında birleştirildi; Gemini AI RCA yanıtı bekleniyor...",
          "ok"
        );
        pollForRca(found.id, 10, 2000);
      } catch (err) {
        setBanner("Incident oluştu, AI RCA tetikleme uyarısı: " + err.message, "");
      }
    } catch (err) {
      setBanner("Demo simülasyonu başarısız: " + err.message, "err");
    } finally {
      btn.disabled = false;
    }
  }

  // Event listeners
  document.getElementById("tabLogin").addEventListener("click", () => {
    document.getElementById("tabLogin").classList.add("active");
    document.getElementById("tabRegister").classList.remove("active");
    document.getElementById("loginForm").classList.remove("hidden");
    document.getElementById("registerForm").classList.add("hidden");
  });

  document.getElementById("tabRegister").addEventListener("click", () => {
    document.getElementById("tabRegister").classList.add("active");
    document.getElementById("tabLogin").classList.remove("active");
    document.getElementById("registerForm").classList.remove("hidden");
    document.getElementById("loginForm").classList.add("hidden");
  });

  document.getElementById("loginForm").addEventListener("submit", async (e) => {
    e.preventDefault();
    setBanner("", "");
    const body = {
      email: document.getElementById("loginEmail").value.trim(),
      password: document.getElementById("loginPassword").value,
    };
    const orgId = document.getElementById("loginOrgId").value.trim();
    if (orgId) body.org_id = orgId;
    try {
      const data = await apiFetch("/auth/login", {
        method: "POST",
        body: JSON.stringify(body),
      });
      clearTenantDomState();
      saveSession(data);
      setBanner("Oturum açıldı.", "ok");
      renderAuthState();
    } catch (err) {
      setBanner("Giriş başarısız: " + err.message, "err");
    }
  });

  document.getElementById("registerForm").addEventListener("submit", async (e) => {
    e.preventDefault();
    setBanner("", "");
    try {
      const data = await apiFetch("/auth/register", {
        method: "POST",
        body: JSON.stringify({
          org_name: document.getElementById("regOrgName").value.trim(),
          email: document.getElementById("regEmail").value.trim(),
          password: document.getElementById("regPassword").value,
        }),
      });
      clearTenantDomState();
      saveSession(data);
      setBanner("Yeni kiracı oluşturuldu ve Owner oturumu açıldı.", "ok");
      renderAuthState();
    } catch (err) {
      setBanner("Kayıt başarısız: " + err.message, "err");
    }
  });

  document.getElementById("btnLogout").addEventListener("click", () => {
    saveSession(null);
    clearTenantDomState();
    document.getElementById("tabLogin").classList.add("active");
    document.getElementById("tabRegister").classList.remove("active");
    document.getElementById("loginForm").classList.remove("hidden");
    document.getElementById("registerForm").classList.add("hidden");
    setBanner("Oturum kapatıldı ve ekran verileri temizlendi.", "");
    renderAuthState();
  });

  document.getElementById("btnRefresh").addEventListener("click", () => refreshAll());
  document
    .getElementById("btnSimulate")
    .addEventListener("click", () => simulateBadDeployment());

  document.getElementById("btnAnalyze").addEventListener("click", async () => {
    if (!selectedIncidentId) return;
    const targetId = selectedIncidentId;
    try {
      await apiFetch(
        "/incidents/" + encodeURIComponent(targetId) + "/analyze?force=false",
        { method: "POST" }
      );
      setBanner("AI RCA işi kuyruğa alındı (Event Hubs -> ai-worker), sonuç bekleniyor...", "ok");
      pollForRca(targetId, 10, 2000);
    } catch (err) {
      setBanner("AI RCA tetiklenemedi: " + err.message, "err");
    }
  });

  document.getElementById("navIncidents").addEventListener("click", () => {
    document.getElementById("navIncidents").classList.add("active");
    document.getElementById("navRunbooks").classList.remove("active");
    document.getElementById("viewIncidents").classList.remove("hidden");
    document.getElementById("viewRunbooks").classList.add("hidden");
  });

  document.getElementById("navRunbooks").addEventListener("click", () => {
    document.getElementById("navRunbooks").classList.add("active");
    document.getElementById("navIncidents").classList.remove("active");
    document.getElementById("viewRunbooks").classList.remove("hidden");
    document.getElementById("viewIncidents").classList.add("hidden");
  });

  document
    .getElementById("runbookMdForm")
    .addEventListener("submit", async (e) => {
      e.preventDefault();
      try {
        const res = await apiFetch("/runbooks", {
          method: "POST",
          body: JSON.stringify({
            title: document.getElementById("rbTitle").value.trim(),
            content: document.getElementById("rbContent").value,
            source_type: "markdown",
          }),
        });
        document.getElementById("rbTitle").value = "";
        document.getElementById("rbContent").value = "";
        setBanner("Runbook indekslendi (" + res.chunk_count + " parça).", "ok");
        await loadRunbooks();
      } catch (err) {
        setBanner("Runbook yüklenemedi: " + err.message, "err");
      }
    });

  document
    .getElementById("runbookPdfForm")
    .addEventListener("submit", async (e) => {
      e.preventDefault();
      const fileInput = document.getElementById("rbPdfFile");
      const file = fileInput.files && fileInput.files[0];
      if (!file) return;
      if (file.size > 524288) {
        setBanner("PDF dosyası 512 KB sınırını aşıyor.", "err");
        return;
      }
      const reader = new FileReader();
      reader.onload = async () => {
        try {
          const raw = String(reader.result || "");
          const b64 = raw.includes(",") ? raw.split(",")[1] : raw;
          const res = await apiFetch("/runbooks/pdf", {
            method: "POST",
            body: JSON.stringify({
              title: document.getElementById("rbPdfTitle").value.trim(),
              pdf_base64: b64,
            }),
          });
          document.getElementById("rbPdfTitle").value = "";
          fileInput.value = "";
          setBanner(
            "PDF Runbook indekslendi (" + res.chunk_count + " parça).",
            "ok"
          );
          await loadRunbooks();
        } catch (err) {
          setBanner("PDF yüklenemedi: " + err.message, "err");
        }
      };
      reader.readAsDataURL(file);
    });

  refreshHealth();
  renderAuthState();
})();
