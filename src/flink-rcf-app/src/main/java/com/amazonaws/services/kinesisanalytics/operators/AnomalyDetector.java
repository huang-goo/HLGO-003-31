/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.operators;

import java.io.PrintWriter;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Function;

import org.apache.flink.api.java.utils.ParameterTool;
import com.amazon.randomcutforest.RandomCutForest;
import com.amazon.randomcutforest.runner.LineTransformer;
import com.amazon.randomcutforest.util.ShingleBuilder;

public class AnomalyDetector {
    protected final ParameterTool parameter;
    protected final Function<RandomCutForest, LineTransformer> algorithmInitializer;
    protected LineTransformer algorithm;
    protected ShingleBuilder shingleBuilder;
    protected double[] pointBuffer;
    protected double[] shingleBuffer;

    protected boolean coldStartProtectionEnabled;
    protected double coldStartDecayExponent;
    protected boolean coldStartPadWithZeros;
    protected int shingleSize;
    protected int currentPointCount;
    protected double[] firstPoint;
    protected double[][] pointHistory;

    public AnomalyDetector(ParameterTool parameter, Function<RandomCutForest, LineTransformer> algorithmInitializer) {
    	this.parameter = parameter;
        this.algorithmInitializer = algorithmInitializer;
    }
  
    public List<String> run(Double[] values) {
            if (pointBuffer == null) {
                prepareAlgorithm(values.length);
            }
            
			return processLine(values);
    }

    protected void prepareAlgorithm(int dimensions) {
        pointBuffer = new double[dimensions];
        shingleSize = Integer.parseInt(parameter.get("RcfShingleSize", "1"));
        shingleBuilder = new ShingleBuilder(dimensions, shingleSize,
        		Boolean.parseBoolean(parameter.get("RcfShingleCyclic", "false")));
        shingleBuffer = new double[shingleBuilder.getShingledPointSize()];

        coldStartProtectionEnabled = Boolean.parseBoolean(parameter.get("RcfColdStartProtection", "false"));
        coldStartDecayExponent = Double.parseDouble(parameter.get("RcfColdStartDecayExponent", "1.0"));
        coldStartPadWithZeros = Boolean.parseBoolean(parameter.get("RcfColdStartPadWithZeros", "false"));
        currentPointCount = 0;
        pointHistory = new double[shingleSize][dimensions];

        RandomCutForest forest = RandomCutForest.builder()
        		.numberOfTrees(Integer.parseInt(parameter.get("RcfNumberOfTrees", "50")))
                .sampleSize(Integer.parseInt(parameter.get("RcfSampleSize", "8192")))
                .dimensions(shingleBuilder.getShingledPointSize())
                .lambda(Double.parseDouble(parameter.get("RcfLambda", "0.00001220703125")))
                .randomSeed(Integer.parseInt(parameter.get("RcfRandomSeed", "42")))
                .build();

        algorithm = algorithmInitializer.apply(forest);
    }
   
    protected List<String> processLine(Double[] values) {
        if (values.length != pointBuffer.length) {
            throw new IllegalArgumentException(
                    String.format("Wrong number of values. Exected %d but found %d.",
                            pointBuffer.length, values.length));
        }

        addPoint(values);

        if (currentPointCount == 0) {
            firstPoint = new double[pointBuffer.length];
            System.arraycopy(pointBuffer, 0, firstPoint, 0, pointBuffer.length);
        }
        int historyIndex = currentPointCount % shingleSize;
        System.arraycopy(pointBuffer, 0, pointHistory[historyIndex], 0, pointBuffer.length);
        currentPointCount++;

        shingleBuilder.addPoint(pointBuffer);

        List<String> result;
        boolean isColdStart = !shingleBuilder.isFull();

        if (isColdStart) {
            if (coldStartProtectionEnabled) {
                result = processColdStart();
            } else {
                result = algorithm.getEmptyResultValue();
            }
        } else {
            shingleBuilder.getShingle(shingleBuffer);
            List<String> baseResult = algorithm.getResultValues(shingleBuffer);
            if (coldStartProtectionEnabled) {
                result = augmentResult(baseResult, 1.0, false);
            } else {
                result = baseResult;
            }
        }

		return result;
    }

    protected List<String> processColdStart() {
        double[] partialShingle = buildPartialShingle();
        List<String> baseResult = algorithm.getResultValues(partialShingle);
        double confidence = getConfidence();

        List<String> result = new ArrayList<>();
        if (!baseResult.isEmpty()) {
            try {
                double rawScore = Double.parseDouble(baseResult.get(0));
                double attenuatedScore = rawScore * confidence;
                result.add(Double.toString(attenuatedScore));
            } catch (NumberFormatException e) {
                result.add(baseResult.get(0));
            }
        }

        return augmentResult(result, confidence, true);
    }

    protected double[] buildPartialShingle() {
        int dimensions = pointBuffer.length;
        int totalSize = shingleSize * dimensions;
        double[] partial = new double[totalSize];

        int pointsToCopy = Math.min(currentPointCount, shingleSize);
        int padPoints = shingleSize - pointsToCopy;

        for (int i = 0; i < padPoints; i++) {
            for (int j = 0; j < dimensions; j++) {
                if (coldStartPadWithZeros) {
                    partial[i * dimensions + j] = 0.0;
                } else {
                    partial[i * dimensions + j] = firstPoint[j];
                }
            }
        }

        for (int i = 0; i < pointsToCopy; i++) {
            int srcIdx = currentPointCount - pointsToCopy + i;
            for (int j = 0; j < dimensions; j++) {
                partial[(padPoints + i) * dimensions + j] = getHistoricalPoint(srcIdx, j);
            }
        }

        return partial;
    }

    protected double getHistoricalPoint(int index, int dimension) {
        int historyIndex = index % shingleSize;
        return pointHistory[historyIndex][dimension];
    }

    protected double getConfidence() {
        if (shingleSize <= 1) {
            return 1.0;
        }
        double ratio = Math.min((double) currentPointCount / (double) shingleSize, 1.0);
        return Math.pow(ratio, coldStartDecayExponent);
    }

    protected List<String> augmentResult(List<String> baseResult, double confidence, boolean isColdStart) {
        List<String> result = new ArrayList<>(baseResult);
        result.add(Double.toString(confidence));
        result.add(Boolean.toString(isColdStart));
        return result;
    }

   
    protected void addPoint(Double[] val) {
        for (int i = 0; i < pointBuffer.length; i++) {
            pointBuffer[i] = val[i];
        }
    }

    protected void finish(PrintWriter out) {

    }

 
    protected int getPointSize() {
        return pointBuffer != null ? pointBuffer.length : 0;
    }

    protected int getShingleSize() {
        return shingleBuffer != null ? shingleBuffer.length : 0;
    }

    public boolean isColdStartProtectionEnabled() {
        return coldStartProtectionEnabled;
    }

    public boolean isInColdStart() {
        return shingleBuilder != null && !shingleBuilder.isFull();
    }

    public double getCurrentConfidence() {
        return getConfidence();
    }

    public int getCurrentPointCount() {
        return currentPointCount;
    }

    public int getRequiredShingleSize() {
        return shingleSize;
    }
}
