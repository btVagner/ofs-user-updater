SELECT recurso, descricao FROM permissoes WHERE recurso = 'relatorios.eficiencia_operacional';
SELECT pf.id, pf.nome FROM perfis pf
JOIN perfil_permissao pp ON pp.perfil_id = pf.id
JOIN permissoes pm ON pm.id = pp.permissao_id
WHERE pm.recurso = 'relatorios.eficiencia_operacional';
