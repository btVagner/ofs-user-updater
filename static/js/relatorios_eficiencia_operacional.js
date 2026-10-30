document.addEventListener("DOMContentLoaded", () => {
    const root = document.getElementById("efficiencyReport");
    if (!root) return;
    const form = document.getElementById("efficiencyForm");
    const filters = document.getElementById("efficiencyFilters");
    const start = document.getElementById("startEfficiencyReport");
    const errorBox = document.getElementById("efficiencyError");
    const statusBox = document.getElementById("efficiencyStatus");
    const retry = document.getElementById("retryEfficiencyStatus");
    const toasts = document.getElementById("toastContainer");
    if (!root.querySelector('input[name="fields"]') ||
        !document.getElementById("selectAllEfficiencyFields") ||
        !document.getElementById("clearEfficiencyFields") ||
        !/^[a-f0-9]{32}$/.test(root.dataset.pageId || "")) {
        if (filters) filters.disabled = true;
        if (start) start.disabled = true;
        if (errorBox) {
            errorBox.hidden = false;
            errorBox.textContent = "Esta página está desatualizada. Reinicie o servidor local e atualize a tela com Ctrl+F5 para carregar os campos selecionáveis.";
        }
        return;
    }
    let scope = null;
    let runningJob = null;
    let submitting = false;
    let closed = false;
    let timer = null;

    // Results belong to this visit only. Older stored job IDs are never restored.
    try { sessionStorage.removeItem(`ofs-efficiency-job:${root.dataset.userId}`); } catch (_) { /* Optional storage. */ }
    const checked = (container, name) => Array.from(container.querySelectorAll(`input[name="${name}"]:checked`), input => input.value);
    const selectedTypes = () => checked(root, "activityTypes");
    const fieldGroup = () => scope ? root.querySelector(`[data-fields-scope="${scope}"]`) : null;
    const selectedFields = () => fieldGroup() ? checked(fieldGroup(), "fields") : [];
    const jobUrl = (kind, id) => root.dataset[kind + "Url"].replace("__JOB_ID__", encodeURIComponent(id));

    function showError(message = "") {
        errorBox.textContent = message;
        errorBox.hidden = !message;
    }
    function updateSelection() {
        const count = selectedTypes().length;
        const label = scope === "redes" ? "Redes" : "Casa Cliente + B2B Helix";
        document.getElementById("selectionSummary").textContent = scope
            ? `${label}: ${count} tipo${count === 1 ? "" : "s"} selecionado${count === 1 ? "" : "s"}.`
            : "Escolha Casa Cliente ou Redes para começar.";
        if (scope) {
            const total = fieldGroup().querySelectorAll('input[name="fields"]').length;
            document.getElementById("columnSummary").textContent = `${selectedFields().length} de ${total} campos selecionados para o XLSX.`;
        }
        start.disabled = closed || submitting || Boolean(runningJob) || !count || !selectedFields().length;
        filters.disabled = closed || submitting || Boolean(runningJob);
    }
    root.querySelectorAll("[data-scope]").forEach(button => {
        button.addEventListener("click", () => {
            scope = button.dataset.scope;
            root.querySelectorAll("[data-scope]").forEach(item => {
                item.setAttribute("aria-pressed", String(item === button));
                item.classList.toggle("active", item === button);
            });
            root.querySelectorAll("[data-types-scope]").forEach(group => {
                const chosen = group.dataset.typesScope === scope;
                group.hidden = !chosen;
                group.querySelectorAll("input").forEach(input => { input.checked = chosen; });
            });
            root.querySelectorAll("[data-fields-scope]").forEach(group => {
                group.hidden = group.dataset.fieldsScope !== scope;
                group.querySelectorAll("input").forEach(input => { input.disabled = group.hidden; });
            });
            showError();
            updateSelection();
        });
    });
    document.getElementById("clearActivityTypes").addEventListener("click", () => {
        root.querySelectorAll('input[name="activityTypes"]').forEach(input => { input.checked = false; });
        updateSelection();
    });
    function toggleFields(selected) {
        fieldGroup()?.querySelectorAll('input[name="fields"]').forEach(input => { input.checked = selected; });
        updateSelection();
    }
    document.getElementById("selectAllEfficiencyFields").addEventListener("click", () => toggleFields(true));
    document.getElementById("clearEfficiencyFields").addEventListener("click", () => toggleFields(false));
    form.addEventListener("change", updateSelection);
    const today = new Date();
    const date = `${today.getFullYear()}-${String(today.getMonth() + 1).padStart(2, "0")}-${String(today.getDate()).padStart(2, "0")}`;
    ["dateFrom", "dateTo"].forEach(id => { document.getElementById(id).value = date; });

    async function requestJson(url, options = {}) {
        const response = await fetch(url, {
            credentials: "same-origin", headers: {"Content-Type": "application/json", "X-Report-CSRF": root.dataset.csrf}, ...options,
        });
        let body;
        try { body = await response.json(); }
        catch (_) { throw new Error("Sessão indisponível. Recarregue a página para continuar."); }
        if (!response.ok || !body.ok) {
            const error = new Error(body.error || "Não foi possível concluir a solicitação.");
            error.status = response.status;
            throw error;
        }
        return body;
    }
    function completionToast(job) {
        if (document.getElementById(`toast-job-${job.job_id}`)) return;
        const toast = document.createElement("div");
        toast.id = `toast-job-${job.job_id}`;
        toast.className = "toast-msg success toast-persistent";
        const body = document.createElement("div"); body.className = "toast-body";
        const title = document.createElement("div"); title.className = "toast-title"; title.textContent = "Extração concluída";
        const text = document.createElement("div"); text.className = "toast-text";
        text.textContent = `Relatório pronto para download. Linhas extraídas: ${Number(job.total_rows || 0).toLocaleString("pt-BR")}.`;
        const actions = document.createElement("div"); actions.className = "toast-buttons";
        const download = document.createElement("button"); download.type = "button"; download.className = "toast-action download"; download.textContent = "Download XLSX";
        const discard = document.createElement("button"); discard.type = "button"; discard.className = "toast-action discard"; discard.textContent = "Descartar extração";
        download.addEventListener("click", () => {
            window.location.href = jobUrl("download", job.job_id);
            toast.remove();
        });
        discard.addEventListener("click", async () => {
            if (!confirm("Ao descartar esta extração, será necessário executar o relatório novamente. Deseja continuar?")) return;
            download.disabled = discard.disabled = true;
            try {
                await requestJson(jobUrl("discard", job.job_id), {method: "POST", body: "{}"});
                toast.remove();
            } catch (error) {
                if (error.status === 404) toast.remove();
                else showError(error.message || "Não foi possível descartar. Tente novamente.");
            } finally { download.disabled = discard.disabled = false; }
        });
        actions.append(download, discard); body.append(title, text, actions); toast.append(body); toasts.append(toast);
    }
    function renderJob(job) {
        statusBox.hidden = false;
        document.getElementById("jobPhase").textContent = job.error || job.phase;
        document.getElementById("jobRows").textContent = `${Number(job.rows_so_far || 0).toLocaleString("pt-BR")} atividades extraídas.`;
        document.getElementById("jobContext").textContent = `${job.scope === "redes" ? "Redes" : "Casa Cliente + B2B Helix"} · ${job.dateFrom} a ${job.dateTo} · Todos os status.`;
        retry.hidden = true;
        if (job.status === "completed") {
            completionToast(job);
            runningJob = null;
        } else if (job.status === "failed") {
            showError(job.error || "Falha na extração. Tente novamente.");
            requestJson(jobUrl("discard", job.job_id), {method: "POST", body: "{}"}).catch(() => {});
            runningJob = null;
        }
        updateSelection();
        return Boolean(runningJob);
    }
    async function poll() {
        clearTimeout(timer);
        if (closed || !runningJob) return;
        const id = runningJob;
        retry.hidden = true;
        try {
            const data = await requestJson(jobUrl("status", id));
            if (closed || runningJob !== id) return;
            showError();
            if (renderJob(data.job)) timer = setTimeout(poll, 1500);
        } catch (error) {
            if (closed) return;
            showError(error.message || "Não foi possível consultar o andamento. Tente novamente.");
            if (error.status === 404) { runningJob = null; updateSelection(); }
            else { statusBox.hidden = false; retry.hidden = false; }
        }
    }
    retry.addEventListener("click", poll);
    form.addEventListener("submit", async event => {
        event.preventDefault();
        if (closed || submitting || runningJob || !selectedTypes().length || !selectedFields().length) return;
        const dateFrom = document.getElementById("dateFrom").value;
        const dateTo = document.getElementById("dateTo").value;
        if (dateTo < dateFrom) { showError("A data final não pode ser menor que a data inicial."); return; }
        const payload = {scope, dateFrom, dateTo, activityTypes: selectedTypes(), fields: selectedFields(), pageId: root.dataset.pageId};
        submitting = true; showError(); updateSelection();
        try {
            const data = await requestJson(root.dataset.startUrl, {method: "POST", body: JSON.stringify(payload)});
            if (closed) return;
            runningJob = data.jobId;
            document.getElementById("jobPhase").textContent = "Extração iniciada. Consultando andamento…";
            statusBox.hidden = false;
            await poll();
        } catch (error) {
            if (error.status === 410) closed = true;
            showError(error.message || "Não foi possível iniciar a extração. Tente novamente.");
        } finally { submitting = false; updateSelection(); }
    });

    const heartbeatTimer = setInterval(async () => {
        if (closed) return;
        try { await requestJson(root.dataset.heartbeatUrl, {method: "POST", body: "{}"}); }
        catch (error) {
            if (error.status === 410) {
                closed = true; clearTimeout(timer); toasts.replaceChildren(); updateSelection(); showError(error.message);
            }
        }
    }, 20000);
    window.addEventListener("pagehide", () => {
        closed = true; clearTimeout(timer); clearInterval(heartbeatTimer); toasts.replaceChildren();
        const body = JSON.stringify({csrfToken: root.dataset.csrf});
        try {
            if (navigator.sendBeacon(root.dataset.abandonUrl, new Blob([body], {type: "application/json"}))) return;
        } catch (_) { /* Keepalive and server expiry are fallbacks. */ }
        fetch(root.dataset.abandonUrl, {method: "POST", credentials: "same-origin", keepalive: true,
            headers: {"Content-Type": "application/json"}, body}).catch(() => {});
    });
    window.addEventListener("pageshow", event => {
        if (event.persisted) { closed = true; updateSelection(); showError("A extração foi descartada ao sair desta tela. Recarregue a página para iniciar outra."); }
    });
    updateSelection();
});
