-- 比较线程标识是否与锁中标示一致
if(redis.call("get",KEYS[1])==ARVG[1]) then
    -- 释放锁
    return redis.call("del",KEYS[1])
end
return 0