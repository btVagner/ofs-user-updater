# Escala dos técnicos

O painel apresenta a semana atual e a próxima, de segunda a domingo, para
os técnicos ativos (`TCV`, `TCP`, `TCW`) da hierarquia OFS já mantida no MySQL.
Ele exibe jornada regular e plantão separadamente. Uma data ausente na resposta
aparece como **Sem registro**, e uma jornada explícita `non-working` aparece
como **Não trabalha**. O painel apresenta horários locais planejados pelo OFS.

A sincronização usa o `GET /calendars` em lote e grava duas semanas por raiz,
substituindo a versão anterior somente após a coleta terminar. O arquivo de
exportação e os módulos de ponto não fazem parte deste fluxo. O snapshot mantém
identificação operacional, área, bucket e horário de jornada. Motivos de ausência
e comentários do OFS não são armazenados. Ao abrir a tela, o servidor lê o MySQL.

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
A sincronização local é executada manualmente. Rode `--sync` de novo para atualizar os dados.

### Servidor Linux

No diretório do projeto e no banco alvo confirmado:

```bash
venv/bin/python tools/ofs_technician_schedule.py --apply
venv/bin/python tools/ofs_technician_schedule.py --validate
```

Em **Gerenciar Perfis**, marque **Visualizar escala dos técnicos** para os perfis
autorizados. A instalação cadastra a permissão sem vinculá-la a perfis. Usuários
com sessão aberta precisam entrar novamente para carregar a mudança.

Copie o modelo `ofs-technician-schedule.service.example` para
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
