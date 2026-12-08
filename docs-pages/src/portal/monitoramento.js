function renderMonitoramento() {
    const pt = lang === 'pt';
    const t = (a,b) => pt ? a : b;

    const host = document.createElement('section');
    host.className = 'monitor-page';
    stage.replaceChildren(host);

    function el(tag, text, cls) {
        const e = document.createElement(tag);
        if (text !== undefined) e.textContent = text;
        if (cls) e.className = cls;
        return e;
    }

    function cards(parent, items) {
        const grid = el('div', undefined, 'monitor-grid');

        items.forEach(([label,value]) => {
            const card = el('article', undefined, 'monitor-card');
            card.append(el('strong', value ?? '—'), el('span', label));
            grid.append(card);
        });

        parent.append(grid);
    }

    function link(parent, text, href) {
        const a = el('a', text);
        a.href = href;
        parent.append(a);
    }

    host.append(
        el('span', 'GOVHUB CIDADES', 'monitor-kicker'),
        el('h1', t('Monitoramento', 'Monitoring')),
        el('p', t(
            'Acompanhe a evolução das frentes de trabalho e da arquitetura de dados.',
            'Track workstreams and data architecture.'
        ))
    );

    const status = el('p', t('Carregando...', 'Loading...'));
    host.append(status);

    async function carregar() {
        try {
            const responses = await Promise.all([
                fetch('data/monitoramento.json', {cache:'no-cache'}),
                fetch('data/conjuntura.json', {cache:'no-cache'})
            ]);

            if (responses.some(r => !r.ok)) {
                throw new Error('HTTP error');
            }

            const [d,c] = await Promise.all(
                responses.map(r => r.json())
            );

            if (!host.isConnected) return;

            status.remove();

            const m = d.metricas;

            cards(host, [
                [t('Modelos dbt','dbt models'), m.total_modelos],
                [t('Frentes','Workstreams'), m.total_dominios],
                [t('Testes definidos','Defined tests'), m.total_testes],
                ['DAGs', m.total_dags]
            ]);

            host.append(el('h2', 'Medallion'));

            const seletor = el('select');
            seletor.setAttribute('aria-label', t('Frente','Workstream'));

            const todos = el('option', t('Todas as frentes','All workstreams'));
            todos.value = 'todos';
            seletor.append(todos);

            d.dominios.forEach(f => {
                const opt = el('option', f.rotulo);
                opt.value = f.slug;
                seletor.append(opt);
            });

            host.append(seletor);

            const painel = el('div');
            host.append(painel);

            const layers = [
                ['bronze','Bronze','#ae713e'],
                ['silver',t('Prata','Silver'),'#94a3b8'],
                ['gold',t('Ouro','Gold'),'#c49a28'],
                ['outros',t('Auxiliares','Other'),'#795cff']
            ];

            function desenhar() {
                painel.replaceChildren();

                const frentes = d.dominios.filter(
                    f => seletor.value === 'todos' || f.slug === seletor.value
                );

                const totais = layers.map(([key,label]) => [
                    label,
                    frentes.reduce((a,f) => a+(f.camadas[key]||0),0)
                ]);

                cards(painel, totais);

                painel.append(el('h2', t('Frentes de trabalho','Workstreams')));

                frentes.forEach(f => {
                    const card = el('article', undefined, 'monitor-card');

                    const title = el('button', `${f.rotulo} — ${f.total}`);
                    title.className = 'monitor-domain';

                    title.onclick = () => {
                        seletor.value = seletor.value === f.slug
                            ? 'todos' : f.slug;
                        desenhar();
                    };

                    card.append(title);

                    const bar = el('div', undefined, 'monitor-bar');

                    layers.forEach(([key,label,color]) => {
                        const n = f.camadas[key] || 0;
                        const part = el('span');

                        part.style.background = color;
                        part.style.width = `${f.total ? n/f.total*100 : 0}%`;
                        part.title = `${label}: ${n}`;

                        bar.append(part);
                    });

                    card.append(bar);

                    card.append(el('p', layers.map(([key,label]) =>
                        `${label}: ${f.camadas[key]||0}`
                    ).join(' · ')));

                    card.append(el('p',
                        `${t('Testes definidos','Defined tests')}: ${f.testes}`
                    ));


                    painel.append(card);
                });

                if (seletor.value === 'conjuntura') {
                    painel.append(el('h2', t(
                        'Boletim de Conjuntura da Construção Civil',
                        'Construction economic outlook bulletin'
                    )));

                    cards(painel, [
                        [t('Quadros','Tables'),c.total_quadros],
                        [t('Testes definidos','Defined tests'),c.total_testes],
                        [t('Modelos de qualidade','Quality models'),c.total_qualidade]
                    ]);

                    Object.entries(c.paginas).forEach(([pagina,modelos]) => {
                        const detalhes = el('details',undefined,'monitor-card');

                        detalhes.append(el('summary',
                            `${t('Página','Page')} ${pagina} — ${modelos.length}`
                        ));

                        modelos.forEach(modelo => {
                            detalhes.append(
                                el('h4',modelo.nome),
                                el('p',modelo.descricao||'—')
                            );
                        });

                        painel.append(detalhes);
                    });

                    c.qualidade.forEach(modelo => {
                        const card = el('article',undefined,'monitor-card');

                        card.append(
                            el('h4',modelo.nome),
                            el('p',modelo.descricao||'—')
                        );

                        painel.append(card);
                    });
                }
            }

            seletor.onchange = desenhar;
            desenhar();

            host.append(el('h2',t('Cobertura das linhas MCMV','Housing program coverage')));

            d.linhas.forEach(l => {
                const card = el('article',undefined,'monitor-card');

                const label = {
                    dominio_identificado: t('Domínio identificado','Domain identified'),
                    dominio_compartilhado: t('Domínio compartilhado','Shared domain'),
                    sem_evidencia: t('Sem evidência','No evidence')
                }[l.status];

                card.append(el('h3',l.rotulo),el('p',label));

                host.append(card);
            });

            host.append(el('p',t(
                'A existência de modelos não comprova cobertura integral ou execução em produção.',
                'Model inventory does not establish complete coverage or production execution.'
            )));

            host.append(el('h2',t('Atualização dos inventários','Inventory updates')));

            const nomes = {
                dbt: t('Modelos de dados', 'Data models'),
                airflow: t('Pipelines de dados', 'Data pipelines'),
                git: t('Histórico do projeto', 'Project history')
            };

            Object.entries(d.coletas).forEach(([k,v]) => {
                const data = v ? new Date(v) : null;

                const horario = data && !isNaN(data.getTime())
                    ? new Intl.DateTimeFormat(
                        pt ? 'pt-BR' : 'en-US',
                        {
                            timeZone: 'America/Sao_Paulo',
                            day: '2-digit',
                            month: '2-digit',
                            year: 'numeric',
                            hour: '2-digit',
                            minute: '2-digit',
                            hour12: false
                        }
                    ).format(data)
                    : '—';

                host.append(el('p',
                    `${nomes[k] || k}: ${horario}`
                ));
            });

            host.append(el('p', t(
                'Horário de Brasília (UTC−3)',
                'Brasilia time (UTC−3)'
            ), 'monitor-timezone'));



        } catch(e) {
            status.textContent = t(
                'Não foi possível carregar o inventário.',
                'Unable to load inventory.'
            );
            if (host.isConnected && !status.isConnected) host.append(status);
            console.error(e);
        }
    }

    carregar();
}
