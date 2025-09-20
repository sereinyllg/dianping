package com.hmdp.service.impl;

import cn.hutool.core.util.StrUtil;
import cn.hutool.json.JSONUtil;
import com.hmdp.dto.Result;
import com.hmdp.entity.ShopType;
import com.hmdp.mapper.ShopTypeMapper;
import com.hmdp.service.IShopTypeService;
import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.hmdp.utils.RedisConstants;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;
import org.springframework.util.CollectionUtils;

import javax.annotation.Resource;
import java.security.Key;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static com.hmdp.utils.RedisConstants.CACHE_SHOP_TYPE_KEY;
import static com.hmdp.utils.RedisConstants.CACHE_SHOP_TYPE_TTL;

/**
 * <p>
 *  服务实现类
 * </p>
 *
 * @author 虎哥
 * @since 2021-12-22
 */
@Service
public class ShopTypeServiceImpl extends ServiceImpl<ShopTypeMapper, ShopType> implements IShopTypeService {

    @Resource
    private StringRedisTemplate stringRedisTemplate;

    @Override
    public Result queryShopType() {

        //法1：String
        /*// 1. 直接查询redis
        String shopTypeJson = stringRedisTemplate.opsForValue().get(RedisConstants.CACHE_SHOP_TYPE_KEY);


        // 2. redis中能查询到直接返回商铺列表
        if(StrUtil.isNotBlank(shopTypeJson)){
            List<ShopType> shopTypeList = JSONUtil.toList(shopTypeJson, ShopType.class);
            return Result.ok(shopTypeList);
        }

        // 3. redis未命中则需查询数据库
        List<ShopType> shopTypeList = query().list();


        // 4. 数据库未命中返回错误信息
        if(shopTypeList == null || shopTypeList.isEmpty()){
            return Result.fail("商铺列表不存在！");
        }

        // 5. 查询到则先写入redis中
        stringRedisTemplate.opsForValue().set(Red
        isConstants.CACHE_SHOP_TYPE_KEY, JSONUtil.toJsonStr(shopTypeList));

        // 6. 返回商品列表
        return Result.ok(shopTypeList);*/

        //法2:List
        String key=CACHE_SHOP_TYPE_KEY;
        List<String> stringList = stringRedisTemplate.opsForList().range(key, 0, -1);

        List<ShopType> typeList = stringList.stream()
                .map(json -> JSONUtil.toBean(json, ShopType.class))
                .collect(Collectors.toList());

        if(!stringList.isEmpty()){
            return Result.ok(typeList);
        }

        List<ShopType> shopTypes = list();

        if(shopTypes.isEmpty()){
            return Result.fail("店铺类型不存在！");
        }

        List<String> shopTypesJson = shopTypes.stream()
                .map(shopType -> JSONUtil.toJsonStr(shopType))
                .collect(Collectors.toList());

        stringRedisTemplate.opsForList().rightPushAll(key,shopTypesJson);

        return Result.ok(shopTypes);
    }

}
