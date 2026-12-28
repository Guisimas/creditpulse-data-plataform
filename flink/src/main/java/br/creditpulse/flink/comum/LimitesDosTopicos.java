package br.creditpulse.flink.comum;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;

/** O que havia nos tópicos na subida do job (substituível nos testes). */
public interface LimitesDosTopicos extends Serializable {

    /** Offsets de uma partição na subida do job. */
    record Limite(long inicio, long fim, long comitado) {}

    Map<String, Limite> ler();

    static String chave(String topico, int particao) {
        return topico + "|" + particao;
    }

    /** Lidos do broker, com o offset já confirmado pelo grupo ({@code -1} se não houver). */
    static LimitesDosTopicos kafka(String job, List<String> topicos) {
        List<String> nomes = new ArrayList<>(topicos);
        return () -> {
            Properties p = new Properties();
            p.put("bootstrap.servers", Ambiente.kafka());
            p.put("group.id", "flink-" + job);
            p.put("enable.auto.commit", "false");
            try (KafkaConsumer<byte[], byte[]> c = new KafkaConsumer<>(p, new ByteArrayDeserializer(),
                    new ByteArrayDeserializer())) {
                List<TopicPartition> particoes = new ArrayList<>();
                for (String nome : nomes) {
                    c.partitionsFor(nome).forEach(i ->
                            particoes.add(new TopicPartition(i.topic(), i.partition())));
                }
                Map<TopicPartition, Long> inicios = c.beginningOffsets(particoes);
                Map<TopicPartition, Long> fins = c.endOffsets(particoes);
                var comitados = c.committed(new java.util.HashSet<>(particoes));
                Map<String, Limite> saida = new HashMap<>();
                for (TopicPartition tp : particoes) {
                    var comitado = comitados.get(tp);
                    saida.put(chave(tp.topic(), tp.partition()), new Limite(inicios.get(tp),
                            fins.get(tp), comitado == null ? -1L : comitado.offset()));
                }
                return saida;
            }
        };
    }
}
