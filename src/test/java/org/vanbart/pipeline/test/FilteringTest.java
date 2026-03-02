package org.vanbart.pipeline.test;

import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.extension.ExtendWith;

import java.util.ArrayList;
import java.util.List;

import io.axual.ksml.testutil.KSMLTest;
import io.axual.ksml.testutil.KSMLTestExtension;
import io.axual.ksml.testutil.KSMLTopic;
import lombok.extern.slf4j.Slf4j;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Example test for the filtering pipeline; it verifies that filtering works as intended by the definition.
 */
@Slf4j
@ExtendWith(KSMLTestExtension.class)
public class FilteringTest {

    @KSMLTopic(topic = "ksml_sensordata_avro", valueSerde = KSMLTopic.SerdeType.AVRO)
    protected TestInputTopic<String, GenericRecord> inputTopic;

    @KSMLTopic(topic = "ksml_sensordata_filtered", valueSerde = KSMLTopic.SerdeType.AVRO)
    protected TestOutputTopic<String, GenericRecord> outputTopic;

    @KSMLTest(topology = "pipelines/filtering.yaml", schemaDirectory = "pipelines/schemas")
    @DisplayName("Records can be filtered by KSML")
    void testFilterAvroRecords() {
        log.debug("testFilterAvroRecords()");

        // the KSML pipeline filters on color "blue": generate some records with varying colors
        List<SensorData> sensorDatas = new ArrayList<>();
        sensorDatas.add(SensorData.builder().color("blue").build());
        sensorDatas.add(SensorData.builder().color("red").build());
        sensorDatas.add(SensorData.builder().color("green").build());
        sensorDatas.add(SensorData.builder().color("blue").build());
        sensorDatas.add(SensorData.builder().color("red").build());

        for (SensorData sensorData : sensorDatas) {
            inputTopic.pipeInput("key", sensorData.toRecord());
        }

        // only the two records with "blue" should be kept
        assertFalse(outputTopic.isEmpty());
        List<GenericRecord> outputValues = outputTopic.readValuesToList();
        assertEquals(2, outputValues.size());
        assertTrue(outputValues.stream()
                .map(rec -> rec.get("color").toString())
                .allMatch(color -> color.equals("blue")));
    }
}
