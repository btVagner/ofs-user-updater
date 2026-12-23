(() => {
    'use strict';
    const root = document.querySelector('[data-schedule-url]');
    if (!root) return;
    const get = id => document.getElementById(`schedule-${id}`);
    const week = get('week'), area = get('area'), bucket = get('bucket'), search = get('search');
    const pageSize = 40;
    const weekdays = ['Seg', 'Ter', 'Qua', 'Qui', 'Sex', 'Sáb', 'Dom'];
    const collator = new Intl.Collator('pt-BR', {numeric: true, sensitivity: 'base'});
    let technicians = [], dates = [], today = '', page = 0, request;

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
        for (const tech of technicians) {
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

    function message(text, retry = false) {
        get('message').hidden = !text;
        get('message-text').textContent = text;
        get('retry').hidden = !retry;
    }

    function hours(shift) {
        const overnight = shift.end < shift.start ? ' (+1 dia)' : '';
        return `${shift.start}–${shift.end}${overnight}`;
    }

    function dayCell(day) {
        const cell = element('td');
        const regular = day?.regular, onCall = day?.on_call;
        if (regular?.status === 'working') cell.append(element('span', hours(regular), 'schedule-hours'));
        if (regular?.status === 'off') cell.append(element('span', 'Não trabalha', 'schedule-off'));
        if (regular?.status === 'unknown') cell.append(element('span', 'Horário indefinido', 'schedule-missing'));
        if (onCall?.status === 'working') cell.append(element('span', `Plantão ${hours(onCall)}`, 'schedule-on-call'));
        if (onCall?.status === 'unknown') cell.append(element('span', 'Plantão indefinido', 'schedule-missing'));
        if (!cell.childElementCount) {
            cell.append(element('span', onCall?.status === 'off' ? 'Sem plantão' : 'Sem registro', 'schedule-missing'));
        }
        return cell;
    }

    function render() {
        const keyword = fold(search.value.trim());
        const rows = technicians.filter(tech => (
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
            const th = element('th', weekdays[index], day === today ? 'schedule-today' : '');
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
            const row = element('tr');
            const label = element('th', tech.name);
            label.scope = 'row';
            label.append(element('span', `${tech.id} · ${tech.bucket}`, 'schedule-resource-details'));
            row.append(label, ...tech.days.map(dayCell));
            return row;
        });
        get('rows').replaceChildren(...body);
        get('grid').hidden = !body.length;
        get('footer').hidden = !body.length;
        get('coverage').textContent = body.length ? `${first + 1}–${first + body.length} de ${rows.length} técnicos` : '';
        get('page').textContent = `${page + 1} de ${pages}`;
        get('previous').disabled = page === 0;
        get('next').disabled = page + 1 >= pages;
        get('clear').disabled = !area.value && !bucket.value && !search.value;
        message(body.length ? '' : 'Nenhum técnico atende aos filtros selecionados.');
    }

    async function load() {
        request?.abort();
        const controller = new AbortController();
        request = controller;
        technicians = [];
        page = 0;
        get('grid').hidden = get('footer').hidden = true;
        area.disabled = bucket.disabled = search.disabled = get('clear').disabled = true;
        root.setAttribute('aria-busy', 'true');
        get('update').textContent = 'Carregando a escala…';
        message('');
        const url = new URL(root.dataset.scheduleUrl, window.location.href);
        url.searchParams.set('week', week.value);
        try {
            const response = await fetch(url, {headers: {Accept: 'application/json'}, signal: controller.signal});
            if (controller.signal.aborted) return;
            if (response.redirected) throw Error('Sua sessão expirou. Entre novamente para ver a escala.');
            const result = await response.json();
            if (controller.signal.aborted) return;
            if (!response.ok || !result.ok) throw Error(result.error || 'Não foi possível carregar a escala.');
            ({dates} = result.data);
            today = result.today;
            get('week-title').textContent = `${shortDate(dates[0])} a ${shortDate(dates[6])} de ${dates[6].slice(0, 4)}`;
            if (!result.data.published_at) {
                get('update').textContent = 'Aguardando sincronização com o OFS';
                message('A escala desta semana ainda não foi publicada.', true);
                return;
            }
            get('update').textContent = `Atualizada em ${new Date(result.data.published_at).toLocaleString('pt-BR', {dateStyle: 'short', timeStyle: 'short', timeZone: 'America/Sao_Paulo'})}`;
            technicians = result.data.technicians.sort((a, b) => collator.compare(a.name, b.name) || collator.compare(a.id, b.id));
            setOptions(area, new Map(technicians.map(tech => [tech.area, tech.area])), 'Todas as áreas');
            bucketOptions();
            area.disabled = bucket.disabled = search.disabled = false;
            render();
        } catch (error) {
            if (controller.signal.aborted) return;
            get('week-title').textContent = 'Escala semanal';
            get('update').textContent = 'Escala indisponível';
            message(error instanceof SyntaxError ? 'Não foi possível carregar a escala. Tente novamente.' : error.message, true);
        } finally {
            if (request === controller) root.setAttribute('aria-busy', 'false');
        }
    }

    week.addEventListener('change', load);
    get('retry').addEventListener('click', load);
    area.addEventListener('change', () => { bucketOptions(); page = 0; render(); });
    bucket.addEventListener('change', () => { page = 0; render(); });
    search.addEventListener('input', () => { page = 0; render(); });
    get('clear').addEventListener('click', () => {
        search.value = area.value = bucket.value = '';
        bucketOptions();
        page = 0;
        render();
    });
    get('previous').addEventListener('click', () => { page--; render(); });
    get('next').addEventListener('click', () => { page++; render(); });
    load();
})();
