# Escala dos técnicos

O painel apresenta a semana atual e a próxima, de segunda a domingo, para
os técnicos ativos (`TCV`, `TCP`, `TCW`) da hierarquia OFS já mantida no MySQL.
Ele exibe jornada regular e plantão separadamente. Uma data ausente na resposta
aparece como **Sem registro**, e uma jornada explícita `non-working` aparece
como **Não trabalha**. O painel apresenta horários locais planejados pelo OFS.

A sincronização usa o `GET /calendars` em lote e grava duas semanas por raiz,
substituindo a versão anterior somente após a coleta terminar. O snapshot mantém
identificação operacional, área, bucket e horário de jornada. Motivos de ausência
e comentários do OFS não são armazenados. A tela e o XLSX leem os dados publicados
no MySQL. O XLSX inclui todos os técnicos que correspondem aos filtros da semana
selecionada.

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
