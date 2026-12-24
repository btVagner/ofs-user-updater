# Escala dos técnicos

O painel apresenta a semana atual e a próxima, de segunda a domingo, para
os técnicos ativos (`TCV`, `TCP`, `TCW`) de **Casa e Cliente** (`02`) e **Redes**
(`REDES`). Use **Operação** para consultar as duas equipes ou apenas uma delas.
Ele exibe jornada regular e plantão separadamente. Uma data ausente na resposta
aparece como **Sem registro**, e uma jornada explícita `non-working` aparece
como **Não trabalha**. O painel apresenta horários locais planejados pelo OFS.

A sincronização usa a hierarquia de Casa e Cliente mantida no MySQL. Para Redes,
valida os vínculos de pai e filho diretamente no OFS e consulta os calendários dos
técnicos confirmados em lotes. O `GET /calendars` abastece a publicação das duas
semanas para as duas operações na mesma transação. O snapshot mantém
identificação operacional, área, bucket e horário de jornada. Motivos de ausência
e comentários do OFS não são armazenados. A tela e o XLSX leem os dados publicados
no MySQL. O XLSX inclui a coluna **Operação** e todos os técnicos que correspondem
aos filtros da semana selecionada.

Clique na linha do técnico para abrir o calendário do mês no OFS. Pelo teclado,
use Enter ou Espaço com o foco no nome. A visão mensal usa a mesma permissão da
escala semanal e exibe jornada, plantão e dias sem registro.
[Calendários na API do OFS](https://docs.oracle.com/en/cloud/saas/field-service/cxfsc/op-rest-ofsccore-v1-calendars-get.html)

**Atualizar escala** inicia uma coleta em segundo plano para as duas semanas.
O intervalo mínimo é de 10 minutos entre inícios de coletas manuais, compartilhado
por todos os usuários. A coleta automática segue o timer e usa o mesmo bloqueio
para evitar execução simultânea. O botão e o XLSX usam a permissão de visualização.

## Instalação

### Ambiente local no Windows

Na pasta do projeto, com o `.env` apontando para o MySQL local:

```powershell
.\venv\Scripts\python.exe tools/ofs_technician_schedule.py --apply
.\venv\Scripts\python.exe tools/ofs_technician_schedule.py --sync
```

Com a aplicação rodando, marque **Visualizar escala dos técnicos** em
**Gerenciar Perfis** para o perfil de teste, salve e faça logout e login.
Abra **Operações → Escala dos técnicos** ou acesse `http://127.0.0.1:5000/ofs/escala-tecnicos`.
A sincronização local pode ser iniciada pelo botão **Atualizar escala** ou pelo `--sync`.

### Exportação mensal pelo terminal

O comando consulta o calendário do mês para o cadastro de técnicos da escala
publicada na semana atual. O XLSX inclui as duas operações e é salvo em
`instance/exports`, salvo se `--output` indicar outro caminho. Use
`--division 02` ou `--division REDES` para selecionar uma operação.

```powershell
.\venv\Scripts\python.exe tools/ofs_technician_schedule.py --export-month 2026-12
```

### Servidor Linux

No diretório do projeto e no banco alvo confirmado:

```bash
venv/bin/python tools/ofs_technician_schedule.py --apply
venv/bin/python tools/ofs_technician_schedule.py --validate
```

Em instalações existentes, rode `--apply` e `--validate` após o pull e antes de
reiniciar o painel. O script cria a tabela de controle do intervalo manual e
preserva as escalas já publicadas. Se o timer já estiver instalado, basta
reiniciar `ofs-painel.service` após a validação.

Em uma instalação com a tabela de controle já criada, a inclusão de Redes usa
as tabelas e o timer existentes. Após reiniciar o painel, use **Atualizar escala**
ou aguarde o próximo disparo do timer para publicar as duas operações.

Em **Gerenciar Perfis**, marque **Visualizar escala dos técnicos** para os perfis
autorizados. A instalação cadastra a permissão sem vinculá-la a perfis. Usuários
com sessão aberta precisam entrar novamente para carregar a mudança.

Na primeira instalação do agendamento, copie o modelo `ofs-technician-schedule.service.example` para
`/etc/systemd/system/ofs-technician-schedule.service`, substituindo usuário e
diretório pelos do painel. Copie `ofs-technician-schedule.timer.example` para
`/etc/systemd/system/ofs-technician-schedule.timer`.

```bash
sudo systemctl daemon-reload
sudo systemctl start ofs-technician-schedule.service
sudo journalctl -u ofs-technician-schedule.service -n 30 --no-pager
sudo systemctl enable --now ofs-technician-schedule.timer
sudo systemctl restart ofs-painel.service
```

A coleta inicial deve terminar com `Escala publicada`. Depois, confirme o menu
em **Operações**, a troca de semana e o atalho **Ver escala** em uma sessão com
permissão. A unit de coleta é `oneshot` e retorna a inativa quando termina.
O timer pode ser conferido com `systemctl list-timers ofs-technician-schedule.timer`.

## Consultar um mês na tela

Após aplicar e validar as tabelas, selecione **Mês** em **Período** e escolha
o mês desejado. **Carregar mês** usa o cadastro publicado da semana atual e
consulta os calendários desse mês no OFS. A visão mensal usa a mesma permissão e
o mesmo intervalo da coleta manual semanal. O timer continua atualizando as semanas.

Uma carga a partir do terminal também publica o mês na tela:

```bash
venv/bin/python tools/ofs_technician_schedule.py --publish-month 2026-12
```
