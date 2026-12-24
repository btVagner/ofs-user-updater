(() => {
    'use strict';
    const root = document.querySelector('[data-schedule-url]');
    if (!root) return;
    const get = id => document.getElementById(`schedule-${id}`);
    const week = get('week'), area = get('area'), bucket = get('bucket'), search = get('search');
    const periodMonth = get('period-month');
    const exportButton = get('export'), refreshButton = get('refresh');
    const monthDialog = get('month-dialog');
    const divisionButtons = [...get('divisions').querySelectorAll('button')];
    const pageSize = 40;
    const weekdays = ['Seg', 'Ter', 'Qua', 'Qui', 'Sex', 'Sáb', 'Dom'];
    const collator = new Intl.Collator('pt-BR', {numeric: true, sensitivity: 'base'});
    const monthFormat = new Intl.DateTimeFormat('pt-BR', {month: 'long', year: 'numeric', timeZone: 'UTC'});
    const fullDateFormat = new Intl.DateTimeFormat('pt-BR', {dateStyle: 'full', timeZone: 'UTC'});
    let technicians = [], dates = [], today = '', page = 0, request;
    let division = '', publishedDivisions = [], periodPublished = false;
    let hasExportRows = false, exporting = false, refreshing = false, cooldownUntil = 0, countdown;
    let monthlyTech, month, monthSelection, monthRequest;
    const loadedMonths = new Map();

    function element(tag, text, className) {
        const node = document.createElement(tag);
        if (text !== undefined) node.textContent = text;
        if (className) node.className = className;
        return node;
    }

    function fold(value) {
        return value.normalize('NFD').replace(/\p{M}/gu, '').toLocaleLowerCase('pt-BR');
    }

    function shortDate(value) {
        return `${value.slice(8, 10)}/${value.slice(5, 7)}`;
    }

    function setOptions(select, options, placeholder) {
        const selected = select.value;
        const sorted = [...options].sort((a, b) => collator.compare(a[1], b[1]));
        select.replaceChildren(new Option(placeholder, ''), ...sorted.map(([value, label]) => new Option(label, value)));
        select.value = options.has(selected) ? selected : '';
    }

    function bucketOptions() {
        const buckets = new Map();
        for (const tech of divisionRows()) {
            if (area.value && tech.area !== area.value) continue;
            buckets.set(tech.bucket_id || 'unassigned', tech.bucket);
        }
        const counts = new Map();
        for (const label of buckets.values()) counts.set(label, (counts.get(label) || 0) + 1);
        for (const [id, label] of buckets) {
            if (counts.get(label) > 1) buckets.set(id, `${label} (${id})`);
        }
        setOptions(bucket, buckets, 'Todos os buckets');
    }

    function divisionRows() {
        return division ? technicians.filter(tech => tech.division === division) : technicians;
    }

    function divisionOptions() {
        const notice = get('division-notice');
        const missing = divisionButtons.filter(button => button.dataset.division && !publishedDivisions.includes(button.dataset.division));
        notice.hidden = !missing.length;
        notice.textContent = missing.length ? `Aguardando primeira coleta: ${missing.map(button => button.textContent).join(', ')}.` : '';
        setOptions(area, new Map(divisionRows().map(tech => [tech.area, tech.area])), 'Todas as áreas');
        bucketOptions();
        for (const button of divisionButtons) {
            button.setAttribute('aria-pressed', String(button.dataset.division === division));
        }
    }

    function message(text, retry = false) {
        get('message').hidden = !text;
        get('message-text').textContent = text;
        get('retry').hidden = !retry;
    }

    async function apiResult(response) {
        if (response.redirected) throw Error('Sua sessão expirou. Entre novamente para acessar a escala.');
        return response.json();
    }

    function setExportAvailable(available) {
        hasExportRows = available;
        exportButton.disabled = exporting || !available;
    }

    function periodParams() {
        return week.value === 'month' ? {month: periodMonth.value} : {week: week.value};
    }

    async function download() {
        const feedback = get('export-feedback');
        feedback.hidden = true;
        exporting = exportButton.disabled = true;
        exportButton.textContent = 'Exportando…';
        try {
            const response = await fetch(root.dataset.exportUrl, {
                method: 'POST', headers: {'Content-Type': 'application/json', 'X-Schedule-CSRF': root.dataset.refreshCsrf},
                body: JSON.stringify({...periodParams(), division, area: area.value, bucket: bucket.value, search: search.value})
            });
            if (!response.ok || response.redirected) {
                const result = await apiResult(response);
                throw Error(result.error || 'Não foi possível exportar a escala.');
            }
            const file = URL.createObjectURL(await response.blob());
            const link = element('a');
            const name = response.headers.get('Content-Disposition')?.match(/filename="?([^";]+)/i)?.[1];
            link.href = file;
            link.download = name || 'escala-tecnicos.xlsx';
            document.body.append(link);
            link.click();
            link.remove();
            setTimeout(() => URL.revokeObjectURL(file), 30000);
        } catch (error) {
            feedback.textContent = error instanceof SyntaxError ? 'Não foi possível exportar a escala.' : error.message;
            feedback.hidden = false;
        } finally {
            exporting = false;
            exportButton.textContent = 'Exportar XLSX';
            setExportAvailable(hasExportRows);
        }
    }

    function renderRefreshButton() {
        clearTimeout(countdown);
        const remaining = Math.max(0, Math.ceil((cooldownUntil - Date.now()) / 1000));
        const monthly = week.value === 'month';
        refreshButton.disabled = refreshing || remaining > 0 || (monthly && !periodMonth.value);
        const action = monthly ? (periodPublished ? 'Atualizar mês' : 'Carregar mês') : 'Atualizar escala';
        refreshButton.textContent = refreshing ? 'Atualizando…' : action;
        if (!refreshing && remaining) {
            const wait = remaining >= 60 ? `${Math.ceil(remaining / 60)} min` : `${remaining} s`;
            refreshButton.textContent = `Atualizar em ${wait}`;
        }
        if (remaining) countdown = setTimeout(renderRefreshButton, 1000);
    }

    function setCooldown(seconds) {
        if (seconds > 0) cooldownUntil = Math.max(cooldownUntil, Date.now() + seconds * 1000);
        renderRefreshButton();
    }

    function refreshFeedback(text, {working = false, error = false} = {}) {
        const feedback = get('feedback');
        feedback.hidden = !text;
        feedback.dataset.error = String(error);
        get('progress').hidden = !working;
        get('feedback-text').textContent = text;
    }

    async function readRefreshStatus({week_start, month} = {}) {
        const url = new URL(root.dataset.refreshUrl, window.location.href);
        if (week_start) url.searchParams.set('week_start', week_start);
        if (month) url.searchParams.set('month', month);
        const response = await fetch(url, {headers: {Accept: 'application/json'}});
        const result = await apiResult(response);
        if (!response.ok || !result.ok) throw Error(result.error || 'Não foi possível acompanhar a atualização.');
        setCooldown(result.data.remaining_seconds);
        return result.data;
    }

    async function waitForPublication(started) {
        const deadline = Date.now() + 30 * 60 * 1000;
        let failures = 0;
        while (Date.now() < deadline) {
            await new Promise(resolve => setTimeout(resolve, 4000));
            let status;
            try {
                status = await readRefreshStatus(started);
                failures = 0;
            } catch (error) {
                if (++failures >= 3) throw error;
                continue;
            }
            if (status.published_at && status.published_at >= started.started_at) return;
            if (!status.running) throw Error('A coleta terminou sem publicar a escala. Tente novamente após o intervalo.');
        }
        throw Error('A coleta está demorando mais que o esperado. Recarregue a escala em alguns minutos.');
    }

    async function refresh() {
        const {month} = periodParams();
        refreshing = true;
        renderRefreshButton();
        refreshFeedback('Consultando o calendário do OFS. Isso pode levar alguns minutos.', {working: true});
        try {
            const response = await fetch(root.dataset.refreshUrl, {
                method: 'POST',
                headers: {Accept: 'application/json', 'Content-Type': 'application/json', 'X-Schedule-CSRF': root.dataset.refreshCsrf},
                body: JSON.stringify(month ? {month} : {})
            });
            const result = await apiResult(response);
            if (!response.ok || !result.ok) {
                setCooldown(result.remaining_seconds);
                throw Error(result.error || 'Não foi possível iniciar a atualização.');
            }
            setCooldown(result.data.remaining_seconds);
            await waitForPublication(result.data);
            await load();
            refreshFeedback(month ? 'Escala mensal publicada.' : 'Escala atualizada para a semana atual e a próxima.');
        } catch (error) {
            refreshFeedback(error instanceof SyntaxError ? 'Não foi possível acompanhar a atualização.' : error.message, {error: true});
        } finally {
            refreshing = false;
            renderRefreshButton();
        }
    }

    function hours(shift) {
        const overnight = shift.end < shift.start ? ' (+1 dia)' : '';
        return `${shift.start}–${shift.end}${overnight}`;
    }

    function dayParts(day) {
        if (day?.unavailable) return [['Indisponível no OFS', 'schedule-missing', 'unknown']];
        const parts = [];
        const regular = day?.regular, onCall = day?.on_call;
        if (regular?.status === 'working') parts.push([hours(regular), 'schedule-hours', 'working']);
        if (regular?.status === 'off') parts.push(['Não trabalha', 'schedule-off', 'off']);
        if (regular?.status === 'unknown') parts.push(['Horário indefinido', 'schedule-missing', 'unknown']);
        if (onCall?.status === 'working') parts.push([`Plantão ${hours(onCall)}`, 'schedule-on-call', 'on-call']);
        if (onCall?.status === 'unknown') parts.push(['Plantão indefinido', 'schedule-missing', 'unknown']);
        if (parts.length) return parts;
        return onCall?.status === 'off' ? [['Sem plantão', 'schedule-missing']] : [['Sem registro', 'schedule-missing', 'missing']];
    }

    function dayCell(day) {
        const cell = element('td');
        cell.append(...dayParts(day).map(([text, className]) => element('span', text, className)));
        return cell;
    }

    function calendarDate(value) {
        return new Date(`${value}T00:00:00Z`);
    }

    function selectMonthDay(date, days) {
        monthSelection = date;
        for (const button of get('month-days').querySelectorAll('button')) {
            button.setAttribute('aria-pressed', String(button.dataset.day === date));
        }
        get('month-date').textContent = fullDateFormat.format(calendarDate(date));
        get('month-shifts').replaceChildren(...dayParts(days[date]).map(([text, className]) => element('span', text, className)));
    }

    function renderMonth({days, today}) {
        const first = `${month}-01`;
        const cells = Array.from({length: calendarDate(first).getUTCDay()}, () => element('span'));
        for (const [date, day] of Object.entries(days)) {
            const parts = dayParts(day);
            const button = element('button', Number(date.slice(8, 10)), 'schedule-month-day');
            button.type = 'button';
            button.dataset.day = date;
            if (date === today) button.setAttribute('aria-current', 'date');
            button.setAttribute('aria-label', `${fullDateFormat.format(calendarDate(date))}, ${parts.map(([text]) => text).join(', ')}`);
            const [primary, secondary] = new Set(parts.map(([, , kind]) => kind));
            button.dataset.kind = primary || 'missing';
            if (secondary) button.dataset.secondaryKind = secondary;
            button.addEventListener('click', () => selectMonthDay(date, days));
            cells.push(button);
        }
        get('month-days').replaceChildren(...cells);
        selectMonthDay(monthSelection in days ? monthSelection : today in days ? today : first, days);
        get('month-calendar').hidden = false;
    }

    async function loadMonth() {
        monthRequest?.abort();
        const controller = new AbortController();
        monthRequest = controller;
        get('month-period').textContent = monthFormat.format(calendarDate(`${month}-01`));
        get('month-calendar').hidden = true;
        get('month-message').hidden = true;
        get('month-retry').hidden = true;
        if (loadedMonths.has(month)) {
            renderMonth(loadedMonths.get(month));
            return;
        }
        const requestedMonth = month;
        get('month-status').textContent = 'Consultando o calendário do OFS…';
        get('month-message').hidden = false;
        const url = new URL(root.dataset.monthUrl, window.location.href);
        url.search = new URLSearchParams({resource_id: monthlyTech, month: requestedMonth});
        try {
            const response = await fetch(url, {headers: {Accept: 'application/json'}, signal: controller.signal});
            const result = await apiResult(response);
            if (controller.signal.aborted) return;
            if (!response.ok || !result.ok) throw Error(result.error || 'Não foi possível carregar a escala mensal.');
            loadedMonths.set(requestedMonth, result);
            get('month-message').hidden = true;
            renderMonth(result);
        } catch (error) {
            if (controller.signal.aborted) return;
            get('month-status').textContent = error instanceof SyntaxError ? 'Não foi possível carregar a escala mensal.' : error.message;
            get('month-retry').hidden = false;
        }
    }

    function openMonth(tech) {
        monthlyTech = tech.id;
        monthSelection = week.value !== 'next' && dates.includes(today) ? today : dates[0];
        month = monthSelection.slice(0, 7);
        if (week.value === 'month') {
            const days = Object.fromEntries(dates.map((day, index) => [day, technicianDay(tech, index)]));
            loadedMonths.set(month, {days, today});
        }
        get('month-tech').textContent = `${tech.name} · ${tech.id}`;
        monthDialog.showModal();
        loadMonth();
    }

    function moveMonth(direction) {
        const date = calendarDate(`${month}-01`);
        date.setUTCMonth(date.getUTCMonth() + direction);
        month = date.toISOString().slice(0, 7);
        monthSelection = null;
        loadMonth();
    }

    function technicianDay(tech, index) {
        return tech.calendar_unavailable ? {unavailable: true} : tech.days[index];
    }

    function render() {
        const keyword = fold(search.value.trim());
        const rows = divisionRows().filter(tech => (
            (!area.value || area.value === tech.area) &&
            (!bucket.value || bucket.value === (tech.bucket_id || 'unassigned')) &&
            (!keyword || fold(`${tech.name} ${tech.id}`).includes(keyword))
        ));
        const pages = Math.max(1, Math.ceil(rows.length / pageSize));
        page = Math.min(page, pages - 1);
        const first = page * pageSize;
        const header = element('tr');
        const name = element('th', 'Técnico');
        name.scope = 'col';
        header.append(name);
        dates.forEach((day, index) => {
            const weekday = (calendarDate(day).getUTCDay() + 6) % 7;
            const th = element('th', weekdays[weekday], day === today ? 'schedule-today' : '');
            th.scope = 'col';
            const working = rows.filter(tech => {
                const slot = tech.days[index];
                return slot?.regular?.status === 'working' || slot?.on_call?.status === 'working';
            }).length;
            th.append(element('span', shortDate(day), 'schedule-column-date'),
                element('span', `${working} ${working === 1 ? 'escalado' : 'escalados'}`, 'schedule-column-total'));
            header.append(th);
        });
        get('head').replaceChildren(header);
        const body = rows.slice(first, first + pageSize).map(tech => {
            const row = element('tr', undefined, 'schedule-technician-row');
            const label = element('th');
            label.scope = 'row';
            const name = element('button', tech.name, 'schedule-technician-name');
            name.type = 'button';
            name.setAttribute('aria-label', `Ver escala mensal de ${tech.name}`);
            name.setAttribute('aria-haspopup', 'dialog');
            name.setAttribute('aria-controls', monthDialog.id);
            const operation = divisionButtons.find(option => option.dataset.division === tech.division)?.textContent;
            label.append(name, element('span', [tech.id, operation, tech.bucket].filter(Boolean).join(' · '), 'schedule-resource-details'));
            row.append(label, ...dates.map((_, index) => dayCell(technicianDay(tech, index))));
            row.addEventListener('click', () => {
                name.focus({preventScroll: true});
                openMonth(tech);
            });
            return row;
        });
        get('rows').replaceChildren(...body);
        get('grid').hidden = !body.length;
        get('footer').hidden = !body.length;
        get('coverage').textContent = body.length ? `${first + 1}–${first + body.length} de ${rows.length} técnicos` : '';
        get('page').textContent = `${page + 1} de ${pages}`;
        get('previous').disabled = page === 0;
        get('next').disabled = page + 1 >= pages;
        get('clear').disabled = !division && !area.value && !bucket.value && !search.value;
        setExportAvailable(rows.length > 0);
        if (division && !publishedDivisions.includes(division)) {
            message('A escala desta operação ainda não foi publicada.');
        } else {
            message(body.length ? '' : 'Nenhum técnico atende aos filtros selecionados.');
        }
    }

    async function load() {
        request?.abort();
        const controller = new AbortController();
        request = controller;
        technicians = [];
        page = 0;
        const monthly = week.value === 'month';
        const period = periodParams();
        const grid = get('grid');
        const title = get('week-title');
        get('month-control').hidden = !monthly;
        title.classList.toggle('schedule-month-heading', monthly);
        grid.classList.toggle('schedule-month-grid-view', monthly);
        periodPublished = false;
        renderRefreshButton();
        setExportAvailable(false);
        get('grid').hidden = get('footer').hidden = true;
        area.disabled = bucket.disabled = search.disabled = get('clear').disabled = true;
        divisionButtons.forEach(button => { button.disabled = true; });
        get('division-notice').hidden = true;
        root.setAttribute('aria-busy', 'true');
        get('update').textContent = 'Carregando a escala…';
        message('');
        try {
            if (monthly && !period.month) {
                title.textContent = 'Escala mensal';
                get('update').textContent = '';
                message('Selecione um mês.');
                return;
            }
            const url = new URL(root.dataset.scheduleUrl, window.location.href);
            url.search = new URLSearchParams(period);
            const response = await fetch(url, {headers: {Accept: 'application/json'}, signal: controller.signal});
            if (controller.signal.aborted) return;
            const result = await apiResult(response);
            if (controller.signal.aborted) return;
            if (!response.ok || !result.ok) throw Error(result.error || 'Não foi possível carregar a escala.');
            ({dates} = result.data);
            today = result.today;
            const lastDay = dates.at(-1);
            title.textContent = monthly ? monthFormat.format(calendarDate(dates[0]))
                : `${shortDate(dates[0])} a ${shortDate(lastDay)} de ${lastDay.slice(0, 4)}`;
            grid.style.setProperty('--schedule-days', dates.length);
            if (!result.data.published_at) {
                get('update').textContent = 'Aguardando sincronização com o OFS';
                message(monthly ? 'Este mês ainda não foi carregado. Use Carregar mês para consultar o OFS.'
                    : 'A escala desta semana ainda não foi publicada.', !monthly);
                return;
            }
            periodPublished = true;
            renderRefreshButton();
            get('update').textContent = `Atualizada em ${new Date(result.data.published_at).toLocaleString('pt-BR', {dateStyle: 'short', timeStyle: 'short', timeZone: 'America/Sao_Paulo'})}`;
            technicians = result.data.technicians.sort((a, b) => collator.compare(a.name, b.name) || collator.compare(a.id, b.id));
            publishedDivisions = result.data.published_divisions;
            divisionOptions();
            divisionButtons.forEach(button => { button.disabled = false; });
            area.disabled = bucket.disabled = search.disabled = false;
            render();
        } catch (error) {
            if (controller.signal.aborted) return;
            title.textContent = monthly ? 'Escala mensal' : 'Escala semanal';
            get('update').textContent = 'Escala indisponível';
            message(error instanceof SyntaxError ? 'Não foi possível carregar a escala. Tente novamente.' : error.message, true);
        } finally {
            if (request === controller) root.setAttribute('aria-busy', 'false');
        }
    }

    week.addEventListener('change', load);
    periodMonth.addEventListener('change', load);
    get('retry').addEventListener('click', load);
    for (const button of divisionButtons) {
        button.addEventListener('click', () => {
            division = button.dataset.division;
            page = 0;
            divisionOptions();
            render();
        });
    }
    area.addEventListener('change', () => { bucketOptions(); page = 0; render(); });
    bucket.addEventListener('change', () => { page = 0; render(); });
    search.addEventListener('input', () => { page = 0; render(); });
    get('clear').addEventListener('click', () => {
        division = search.value = area.value = bucket.value = '';
        divisionOptions();
        page = 0;
        render();
    });
    get('previous').addEventListener('click', () => { page--; render(); });
    get('next').addEventListener('click', () => { page++; render(); });
    exportButton.addEventListener('click', download);
    refreshButton.addEventListener('click', refresh);
    get('month-close').addEventListener('click', () => monthDialog.close());
    get('month-previous').addEventListener('click', () => moveMonth(-1));
    get('month-next').addEventListener('click', () => moveMonth(1));
    get('month-retry').addEventListener('click', loadMonth);
    monthDialog.addEventListener('close', () => {
        monthRequest?.abort();
        loadedMonths.clear();
    });
    readRefreshStatus().catch(() => renderRefreshButton());
    load();
})();
