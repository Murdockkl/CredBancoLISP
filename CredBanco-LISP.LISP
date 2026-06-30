;;; Sistema de Análise de Crédito Bancário - Pipeline Funcional

;; ============================================================
;; 1. DEFINIÇÃO DE ESTRUTURAS DE DADOS (IMUTÁVEIS)
;; ============================================================

(defstruct cliente
   "Perfil completo do cliente"
      id
      nome
      renda-mensal
      idade
      historico-dividas ; lista de valores em atraso
      score             ; 0-1000
      valor-solicitado
      prazo-meses)

(defstruct decisao-credito
   "Resultado final da análise"
      cliente-id
      aprovado
      limite-maximo
      taxa-juros-anual
      motivo-reprovacao
      score-final)

;; ============================================================
;; 2. FUNÇÕES PURAS DE TRANSFORMAÇÃO (PIPELINE)
;; ============================================================

;; 2.1 Validações de elegibilidade básica

(defun valida-idade-minima (cliente)
   "Verifica se cliente tem pelo menos 18 anos"
   (if (>= (cliente-idade cliente) 18)
      cliente
      (progn
         (format t "~&[REPROVADO] Cliente ~a: idade mínima não atingida~%"
                 (cliente-nome cliente))
         nil)))

(defun valida-renda-minima (cliente)
   "Verifica renda mensal mínima de R$ 2.000"
    (if (>= (cliente-renda-mensal cliente) 2000)
       cliente
       (progn
          (format t "~&[REPROVADO] Cliente ~a: renda abaixo do mínimo~%"
                  (cliente-nome cliente))
          nil)))

(defun valida-score-minimo (cliente)
   "Score mínimo de 300 pontos"
   (if (>= (cliente-score cliente) 300)
      cliente
      (progn
         (format t "~&[REPROVADO] Cliente ~a: score abaixo do mínimo~%"
                 (cliente-nome cliente))
         nil)))

(defun valida-historico-dividas (cliente)
   "Não pode ter dívidas em atraso > R$ 5.000"
   (let ((total-dividas (reduce #'+ (cliente-historico-dividas cliente) :initial-value 0)))
      (if (<= total-dividas 5000)
         cliente
         (progn
            (format t "~&[REPROVADO] Cliente ~a: dívidas em atraso excessivas (R$ ~,2f)~%"
                    (cliente-nome cliente) total-dividas)
            nil))))

;; 2.2 Cálculo do limite máximo de crédito

(defun calcula-limite-base (cliente)
   "Limite base = 40% da renda anual"
   (* (cliente-renda-mensal cliente) 12 0.4))

(defun ajuste-por-score (limite score)
   "Multiplicador baseado no score"
   (cond ((>= score 900) (* limite 1.5))
         ((>= score 700) (* limite 1.2))
         ((>= score 500) limite)
         (t (* limite 0.7))))

(defun ajuste-por-idade (limite idade)
   "Redução para jovens e idosos"
   (cond ((< idade 25) (* limite 0.8))
         ((> idade 60) (* limite 0.9))
         (t limite)))

(defun ajuste-por-dividas (limite dividas)
   "Redução proporcional ao histórico de dívidas"
   (let ((total (reduce #'+ dividas :initial-value 0)))
     (* limite (max 0.5 (- 1 (/ total 10000))))))

(defun calcula-limite-maximo (cliente)
   "Pipeline de cálculo do limite máximo"
   (let* ((limite-base (calcula-limite-base cliente))
         (limite-score (ajuste-por-score limite-base (cliente-score cliente)))
         (limite-idade (ajuste-por-idade limite-score (cliente-idade cliente)))
         (limite-final (ajuste-por-dividas limite-idade (cliente-historico-dividas cliente))))
         (max 0 (min 100000 (round limite-final)))))

;; 2.3 Cálculo da taxa de juros (Selic fictícia = 10.75%)

(defun calcula-taxa-base ()
   "Taxa base = Selic + spread (fictício)"
   0.1075) ; 10.75% ao ano

(defun ajuste-taxa-por-score (taxa score)
   "Redução da taxa para bons scores"
   (cond ((>= score 900) (* taxa 0.6))
         ((>= score 700) (* taxa 0.8))
         ((>= score 500) taxa)
         (t (* taxa 1.3))))

(defun ajuste-taxa-por-prazo (taxa prazo)
   "Acréscimo para prazos longos"
   (if (> prazo 24)
       (* taxa 1.15)
       taxa))

(defun ajuste-taxa-por-idade (taxa idade)
   "Acréscimo para jovens e idosos"
   (cond ((< idade 25) (* taxa 1.1))
         ((> idade 60) (* taxa 1.05))
         (t taxa)))

(defun calcula-taxa-juros (cliente)
   "Pipeline de cálculo da taxa de juros"
   (let* ((taxa-base (calcula-taxa-base))
         (taxa-score (ajuste-taxa-por-score taxa-base (cliente-score cliente)))
         (taxa-prazo (ajuste-taxa-por-prazo taxa-score (cliente-prazo-meses cliente)))
         (taxa-final (ajuste-taxa-por-idade taxa-prazo (cliente-idade cliente))))
      (/ (round (* taxa-final 10000)) 100.0))) ; Percentual com 2 casas

;; 2.4 Regra de aprovação final

(defun aprova-credito (cliente limite taxa)
   "Decisão final baseada no valor solicitado"
   (if (<= (cliente-valor-solicitado cliente) limite)
       (make-decisao-credito
          :cliente-id (cliente-id cliente)
          :aprovado t
          :limite-maximo limite
          :taxa-juros-anual taxa
          :motivo-reprovacao nil
          :score-final (cliente-score cliente))
       (make-decisao-credito
          :cliente-id (cliente-id cliente)
          :aprovado nil
          :limite-maximo limite
          :taxa-juros-anual taxa
          :motivo-reprovacao (format nil "Valor solicitado R$ ~,2f excede limite de R$ ~,2f"
                                     (cliente-valor-solicitado cliente) limite)
          :score-final (cliente-score cliente))))

;; ============================================================
;; 3. PIPELINE PRINCIPAL (COMPOSIÇÃO DE FUNÇÕES)
;; ============================================================

(defun analisa-cliente (cliente)
   "Pipeline funcional completo: validações -> cálculos -> decisão"
   (labels ((pipe (x &rest fns)
              "Composição de funções estilo pipeline"
              (if (null fns)
                 x
                 (let ((result (funcall (car fns) x)))
                    (if (null result)
                        nil
                        (apply #'pipe result (cdr fns)))))))

(pipe cliente
      #'valida-idade-minima
      #'valida-renda-minima
      #'valida-score-minimo
      #'valida-historico-dividas
      (lambda (c)
         (let ((limite (calcula-limite-maximo c))
               (taxa (calcula-taxa-juros c)))
            (aprovacao c limite taxa))))))

(defun aprovacao (cliente limite taxa)
   "Wapper para aprovação com logging"
   (let ((decisao (aprova-credito cliente limite taxa)))
      (if (decisao-credito-aprovado decisao)
          (format t "~&[APROVADO] Cliente ~a: Limite R$ ~,2f | Taxa ~,2f%% | Score ~d~%"
                  (cliente-nome cliente)
                  (decisao-credito-limite-maximo decisao)
                  (decisao-credito-taxa-juros-anual decisao)
                  (decisao-credito-score-final decisao))
          (format t "~&[REPROVADO] Cliente ~a: ~a~%"
                  (cliente-nome cliente)
                  (decisao-credito-motivo-reprovacao decisao)))
      decisao))

;; ============================================================
;; 4. FUNÇÃO DE RELATÓRIO (AGREGAÇÃO)
;; ============================================================

(defun relatorio-analises (clientes)
   "Gera relatório estatístico das análises"
   (let* ((decisoes (remove nil (mapcar
      #'analisa-cliente clientes)))
          (aprovados (remove-if-not
      #'decisao-credito-aprovado decisoes))
          (reprovados (remove-if
      #'decisao-credito-aprovado decisoes))
          (taxa-media (if aprovados
                      (/ (reduce #'+ (mapcar #'decisao-credito-taxa-juros-anual aprovados))
                         (length aprovados))
                      0)))

(format t "~%~%========== RELATÓRIO FINAL ==========~%")
(format t "Total analisados: ~d~%" (length clientes))
(format t "Aprovados: ~d (~,1f%)~%" (length aprovados)
        (* 100.0 (/ (length aprovados) (length clientes))))
(format t "Reprovados: ~d~%" (- (length clientes) (length aprovados)))
(format t "Taxa de juros média: ~,2f%~%" taxa-media)
(format t "Limite médio aprovado: R$ ~,2f~%"
        (if aprovados
            (/ (reduce #'+ (mapcar #'decisao-credito-limite-maximo aprovados))
               (length aprovados))
            0))
(format t "======================================~%~%")
decisoes))

;; ============================================================
;; 5. EXEMPLO DE USO (DADOS FICTÍCIOS)
;; ============================================================

(defun exemplo ()
   "Executa análise com 5 clientes fictícios"
   (let ((clientes
          (list
           (make-cliente :id 1 :nome "João Silva" :renda-mensal 5000 :idade 30
                         :historico-dividas '(0 0 0) :score 750
                         :valor-solicitado 15000 :prazo-meses 18)

           (make-cliente :id 2 :nome "Maria Santos" :renda-mensal 3000 :idade 22
                         :historico-dividas '(500 200) :score 680
                         :valor-solicitado 8000 :prazo-meses 12)

           (make-cliente :id 3 :nome "Pedro Oliveira" :renda-mensal 8000 :idade 45
                         :historico-dividas '(1000) :score 920
                         :valor-solicitado 50000 :prazo-meses 36)

           (make-cliente :id 4 :nome "Ana Costa" :renda-mensal 1500 :idade 35
                         :historico-dividas '(0) :score 500
                         :valor-solicitado 3000 :prazo-meses 24)

           (make-cliente :id 5 :nome "Carlos Lima" :renda-mensal 4500 :idade 17
                         :historico-dividas '(0) :score 600
                         :valor-solicitado 5000 :prazo-meses 12))))

      (relatorio-analises clientes)))

;; ============================================================
;; 6. TESTES UNITÁRIOS (VERIFICAÇÃO)
;; ============================================================

(defun testa-pipeline ()
   "Valida o comportamento do pipeline"
   (format t "~%=== TESTES UNITÁRIOS ===~%")

;; Cliente válido
(let ((c (make-cliente :id 99 :nome "Teste Válido" :renda-mensal 5000 :idade 30
                       :historico-dividas '(0) :score 700
                       :valor-solicitado 10000 :prazo-meses 12)))
   (format t "Teste 1 (deve aprovar): ~a~%"
           (if (decisao-credito-aprovado (analisa-cliente c)) "OK" "FALHOU")))

;; Cliente com idade inválida
(let ((c (make-cliente :id 98 :nome "Teste Idade" :renda-mensal 5000 :idade 16
                       :historico-dividas '(0) :score 700
                       :valor-solicitado 1000 :prazo-meses 12)))
   (format t "Teste 2 (deve reprovar por idade): ~a~%"
           (if (null (analisa-cliente c)) "OK" "FALHOU")))

;; Cliente com renda insuficiente
(let ((c (make-cliente :id 97 :nome "Teste Renda" :renda-mensal 1000 :idade 25
                       :historico-dividas '(0) :score 500
                       :valor-solicitado 1000 :prazo-meses 12)))
   (format t "Teste 3 (deve reprovar por renda): ~a~%"
           (if (null (analisa-cliente c)) "OK" "FALHOU")))

(format t "============================~%~%"))

;; ============================================================
;; EXECUÇÃO
;; ============================================================

;; Escreva para rodar:
;;    (testa-pipeline)
;;    (exemplo)
;;    (analisa-cliente (make-cliente ...))