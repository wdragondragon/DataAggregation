package com.jdragon.aggregation.transformer.impl;

import cn.hutool.core.codec.Base64;
import com.jdragon.aggregation.commons.element.Column;
import com.jdragon.aggregation.commons.element.Record;
import com.jdragon.aggregation.commons.element.StringColumn;
import com.jdragon.aggregation.commons.exception.AggregationException;
import com.jdragon.aggregation.core.plugin.Transformer;
import com.jdragon.aggregation.core.transformer.TransformerExecutionOptions;
import com.jdragon.aggregation.transformer.TransformerErrorCode;
import org.apache.commons.lang3.StringUtils;

import java.nio.charset.Charset;
import java.util.Map;

/**
 * SM2加密
 *
 * @Author jdragon
 * @Date 2026/3/27
 */
public class Sm2Str extends Transformer {

    static SM2Encryption sm2Encryption = new SM2Encryption();

    public Sm2Str() {
        super.setTransformerName("sm2_str");
    }

    @Override
    public Record evaluate(Record record, Object... paras) {
        return evaluate(record, Map.of(), paras);
    }

    @Override
    public Record evaluate(Record record, Map<String, Object> context, Object... paras) {
        TransformerExecutionOptions options = TransformerExecutionOptions.from(context);
        int columnIndex;
        String key;
        String option;
        try {
            if (paras.length != 3) {
                throw new RuntimeException("sm2_str paras must be 3");
            }
            columnIndex = (Integer) paras[0];
            key = paras[1].toString();
            option = paras[2].toString();
        } catch (Exception e) {
            throw AggregationException.asException(TransformerErrorCode.TRANSFORMER_ILLEGAL_PARAMETER, "Invalid transformer parameters");
        }

        Column column = record.getColumn(columnIndex);
        try {
            String oriValue = column.asString();
            if (oriValue == null || (!options.transformBlankValues() && StringUtils.isBlank(oriValue))) {
                return record;
            } else {
                //加密操作
                if ("encrypt".equals(option)) {
                    oriValue = encrypt(oriValue, key, options.charset());
                }//解密操作
                else if ("decrypt".equals(option)) {
                    oriValue = decrypt(oriValue, key, options.charset());
                }
                record.setColumn(columnIndex, new StringColumn(oriValue));
            }
        } catch (Exception e) {
            throw AggregationException.asException(TransformerErrorCode.TRANSFORMER_RUN_EXCEPTION, e.getMessage(), e);
        }
        return record;
    }

    //加密操作
    private static String encrypt(String oriValue, String publicKey) throws Exception {
        return encrypt(oriValue, publicKey, Charset.defaultCharset());
    }

    private static String encrypt(String oriValue, String publicKey, Charset charset) throws Exception {
        //公钥加密
        return Base64.encode(sm2Encryption.encrypt(Base64.decode(publicKey), oriValue.getBytes(charset)));
    }

    //解密操作
    private static String decrypt(String oriValue, String privateKey) throws Exception {
        return decrypt(oriValue, privateKey, Charset.defaultCharset());
    }

    private static String decrypt(String oriValue, String privateKey, Charset charset) throws Exception {
        return new String(sm2Encryption.decrypt(Base64.decode(privateKey), Base64.decode(oriValue)), charset);
    }
}
