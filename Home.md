# 코로나 이후 이동 수단의 변화에 대하여

## 목차

* 데이터 전처리
* 코로나 데이터 시각화
* DSRC 데이터 시각화
* 교통카드 데이터 시각화
* KT 유동인구 데이터 시각화
* 서울시 공공자전거 데이터 & 날씨 데이터 시각화
* 결론
* 대안책

## 데이터

* DACON 제공 데이터
  * 한국도로공사 DSRC 데이터
  * 한국교통안전공단 교통카드 데이터
  * KT 행정동별 유동인구 데이터
  * DS4C팀 COVID-19 데이터
* 외부 데이터
  * 서울시 공공자전거 이용현황 - 2019.01.01 ~ 2020.06.30
  * 서울시 공공자전거 신규가입자 정보(일별) - 2019.01.01 ~ 2020.06.30
  * 기상청 기상자료개방포털, 기온 데이터 - 서울 지점, 2019.01.01 ~ 현재
  * 기상청 기상자료개발포털, 강수량 데이터 - 서울 지점, 2019.01.01 ~ 현재

## 데이터 전처리

### DSRC 데이터 전처리

DSRC 데이터 양이 워낙 많아서 모든 데이터를 다 분석하는 것을 어렵다고 판단하여 출근 첨두시(오전 7-10시)에 대해 분석하기 위해 모든 날짜에 대해 해당 시간대의 데이터만 필터링하여 데이터를 새로 생성했습니다. 대용량 파일을 가장 빠르게 읽을 수 있는 fread 함수를 사용하기 위해 data.table 패키지를 사용했으며, 조금이라도 빨리 필터링 된 데이터를 저장하기 위해 병렬 처리 패키지인 doParallel 패키지를 사용했습니다.

<pre>
<code>
library(doParallel)
library(data.table)

cat("\014")
rm(list=ls())
gc()

savedsrc = function(a, b) {
  setwd(a)
  
  cl <- makeCluster(8)
  registerDoParallel(cl)
  
  flist = list.files()
  
  foreach(i=1:length(flist)) %dopar% {
    require(data.table)
    
    dt = fread(flist[i],encoding = "UTF-8")
    dt7to10 = dt[dt$RSE수집시분초>70000 <100000]
    # 위에 코드가 게시글로 올리면 이상하게 나오네요, and 연산자 때문에 그런 것 같은데 다운 받아 보시면 제대로 나옵니다.
    
    write.csv(dt7to10[,-grep('V10', colnames(dt7to10)),with=F], paste0(b,flist[i]), row.names = F, fileEncoding = "UTF-8")
    
  }
  stopCluster(cl)
  
}

savedsrc("C:/Users/USER/dataset/dacon/DSRC원시자료/DSRC_201901", "../DSRC_201901_0710/")
savedsrc("C:/Users/USER/dataset/dacon/DSRC원시자료/DSRC_201902", "../DSRC_201902_0710/")
savedsrc("C:/Users/USER/dataset/dacon/DSRC원시자료/DSRC_201903", "../DSRC_201903_0710/")
savedsrc("C:/Users/USER/dataset/dacon/DSRC원시자료/DSRC_201904", "../DSRC_201904_0710/")
savedsrc("C:/Users/USER/dataset/dacon/DSRC원시자료/DSRC_201905", "../DSRC_201905_0710/")

savedsrc("C:/Users/USER/dataset/dacon/DSRC원시자료/DSRC_202001", "../DSRC_202001_0710/")
savedsrc("C:/Users/USER/dataset/dacon/DSRC원시자료/DSRC_202002", "../DSRC_202002_0710/")
savedsrc("C:/Users/USER/dataset/dacon/DSRC원시자료/DSRC_202003", "../DSRC_202003_0710/")
savedsrc("C:/Users/USER/dataset/dacon/DSRC원시자료/DSRC_202004", "../DSRC_202004_0710/")
savedsrc("C:/Users/USER/dataset/dacon/DSRC원시자료/DSRC_202005", "../DSRC_202005_0710/")
</code>
</pre>

이렇게 모든 날짜에 대해 출근 첨두시만 필터링 된 데이터를 통해 각 일자별, 시간대별로 몇 대의 차량이 RSE 검지기에 탐지 되었는지 카운팅하여 하나의 파일로 만들었습니다.

<pre>
<code>
counting = function(a) {
  setwd(a)
  flist = list.files()
    
  cl <- makeCluster(8)
  registerDoParallel(cl)
  
  d = foreach(i=1:length(flist), .combine = rbind) %dopar% {
    require(data.table)
    dt = fread(flist[i],encoding = "UTF-8")
    dt7to10 = dt[dt$RSE수집시분초>70000 <100000]
    # 위에 코드가 게시글로 올리면 이상하게 나오네요, and 연산자 때문에 그런 것 같은데 다운 받아 보시면 제대로 나옵니다.
    dt7to10$time = substr(dt7to10$RSE수집시분초,1,1)
    final <- dt7to10[!duplicated(dt7to10$가상OBU_ID),]
    tmp = final[, .(count = .N), by = list(date=기준일자, time)]
    tmp
  }
  write.table(d, "../DSRC_count.csv", sep = ",", col.names = !file.exists("../DSRC_count.csv"), append = T, row.names = F)
  
  stopCluster(cl)
}

counting("C:/Users/USER/dataset/dacon/DSRC원시자료/DSRC_201901_0710")
counting("C:/Users/USER/dataset/dacon/DSRC원시자료/DSRC_201902_0710")
counting("C:/Users/USER/dataset/dacon/DSRC원시자료/DSRC_201903_0710")
counting("C:/Users/USER/dataset/dacon/DSRC원시자료/DSRC_201904_0710")
counting("C:/Users/USER/dataset/dacon/DSRC원시자료/DSRC_201905_0710")

counting("C:/Users/USER/dataset/dacon/DSRC원시자료/DSRC_202001_0710")
counting("C:/Users/USER/dataset/dacon/DSRC원시자료/DSRC_202002_0710")
counting("C:/Users/USER/dataset/dacon/DSRC원시자료/DSRC_202003_0710")
counting("C:/Users/USER/dataset/dacon/DSRC원시자료/DSRC_202004_0710")
counting("C:/Users/USER/dataset/dacon/DSRC원시자료/DSRC_202005_0710")
</code>
</pre>

<pre>
<code>
require(data.table)
dsrc_count = fread("C:/Users/USER/dataset/dacon/DSRC원시자료/DSRC_count.csv")
head(dsrc_count,10)
</code>
</pre>

![](https://user-images.githubusercontent.com/38639197/105323586-a22b2980-5c0d-11eb-8d8e-f0223fc5aac3.png)

### 코로나 데이터 전처리

<pre>
<code>
covidtime = fread("C:/Users/USER/dataset/dacon/코로나19확진자데이터/COVID_19(수정)/Time.csv")
head(covidtime, 10)
</code>
</pre>

![](https://user-images.githubusercontent.com/38639197/105323690-c25ae880-5c0d-11eb-9864-f20d270c1d32.png)

제공되는 코로나 데이터는 일별 누적 확진자 수로 되어있기 때문에 diff 함수를 이용해서 일별 발생한 확진자 수로 변환하였습니다.

<pre>
<code>
confirmed_diff = diff(covidtime$confirmed)
confirmed_diff
</code>
</pre>


데이터가 1월20일부터 있기 때문에 1월 20일은 1명으로 추가해줍니다.
국내 최초 코로나 확진자 발생 뉴스(2020.01.20)

![](https://user-images.githubusercontent.com/38639197/105323857-01893980-5c0e-11eb-962a-f1485a709394.png)

데이터가 1월20일부터 있기 때문에 1월 20일은 1명으로 추가해줍니다.
국내 최초 코로나 확진자 발생 뉴스(2020.01.20)

<pre>
<code>
confirmed_diff = c(1, confirmed_diff)
confirmed_diff
</code>
</pre>

![](https://user-images.githubusercontent.com/38639197/105323977-22ea2580-5c0e-11eb-809c-232b0817c82a.png)

## 데이터 시각화

### 코로나 데이터 시각화

월별, 일별, 요일별 패턴을 한 눈에 볼 수 있는 Calendar Heat Map 시각화를 통해 일별 코로나 확진자 수를 시각화했습니다.
(참조 링크: https://towardsdatascience.com/time-series-calendar-heatmaps-9f576578fcfe)


<pre>
<code>
source("https://raw.githubusercontent.com/iascchen/VisHealth/master/R/calendarHeat.R")
#install.packages("chron")

library(repr)
# Change plot size to 15 x 4
options(repr.plot.width=15, repr.plot.height=4)
calendarHeat(dates = covidtime$date, values = confirmed_diff, color = "g2r", varname = "일별 코로나 확진자 수")
</code>
</pre>

<pre>
<code>
Loading required package: lattice

Loading required package: grid

Loading required package: chron
</code>
</pre>

![](https://user-images.githubusercontent.com/38639197/105324427-c0455980-5c0e-11eb-97bd-28971bb35856.png)

1월 20일 최초 국내 확진자를 시작으로 2월 말 ~ 3월 초 동안에 많은 수의 확진자가 나왔으며 이후 점점 감소하면서 안정화가 되어가는 모습을 확인할 수 있습니다. 코로나가 가장 극심했던 시기 전후로 국민들의 이동 패턴에 어떠한 변화가 생겼는지 DSRC 데이터와 대중교통 이용 데이터를 통해 살펴보겠습니다.

### DSRC 데이터 시각화

위에서 전처리한 일자별, 시간대별 DSRC 차량 수 데이터를 불러옵니다.

<pre>
<code>
dsrc_count = fread("C:/Users/USER/dataset/dacon/DSRC원시자료/DSRC_count.csv")
head(dsrc_count)
</code>
</pre>

![](https://user-images.githubusercontent.com/38639197/105324522-e23edc00-5c0e-11eb-9a2d-93b83c2a2891.png)

calendarHeat 함수의 입력 형식에 맞도록 DSRC 데이터의 date 변수를 %Y-%m-%d 형식으로 변환해 주고, 7-9시 데이터를 한 번에 보기 위해 일자별로 그룹핑하여 합계를 구합니다.

<pre>
<code>
dsrc_count$date = as.Date(as.character(dsrc_count$date), "%Y%m%d")
dsrc_count_bydate = dsrc_count[,.(count=sum(count)),by=date]
head(dsrc_count_bydate)
</code>
</pre>

![](https://user-images.githubusercontent.com/38639197/105324781-35189380-5c0f-11eb-9dfd-9834e188b439.png)

코로나 전후로 출근 첨두시(오전 7-10시)에 대해 어떠한 변화가 있었는지 코로나 데이터와 마찬가지로 Calendar Heat Map을 통해 시각화했습니다.

<pre>
<code>
calendarHeat(dates = dsrc_count_bydate$date, values = dsrc_count_bydate$count, color = "g2r", varname = "DSRC(7-9AM)")
</code>
</pre>

![](https://user-images.githubusercontent.com/38639197/105325020-7741d500-5c0f-11eb-8674-c150b8cb374a.png)

코로나 확진자 급증 이후로 DSRC 데이터가 약간 감소했다 시간이 지남에 따라 지난해 보다 증가하는 것을 확인할 수 있습니다. 이번에는 각 시간대별로 어떠한 변화가 있었는지 조금 더 자세하게 살펴보겠습니다.

<pre>
<code>
dsrc_count7 = dsrc_count[dsrc_count$time==7]
calendarHeat(dates = dsrc_count7$date, values = dsrc_count7$count, color = "g2r", varname = "DSRC(7AM)")
</code>
</pre>

![](https://user-images.githubusercontent.com/38639197/105325226-b2dc9f00-5c0f-11eb-8466-780572e37751.png)

7시 기준으로는 코로나 확진자 수가 급증한 2월말에서 3월초 사이에 변화는 미미했고, 오히려 시간이 지남에 따라 전년도 대비 증가하였습니다.

<pre>
<code>
dsrc_count8 = dsrc_count[dsrc_count$time==8]
calendarHeat(dates = dsrc_count8$date, values = dsrc_count8$count, color = "g2r", varname = "DSRC(8AM)")
</code>
</pre>

![](https://user-images.githubusercontent.com/38639197/105325465-f800d100-5c0f-11eb-8f3f-9114b0160088.png)

8시 기준으로는 2월말에서 3월초에 조금 감소하였으나, 7시와 마찬가지로 시간이 지남에 따라 전년도보다 증가한 것을 확인할 수 있습니다.

<pre>
<code>
dsrc_count9 = dsrc_count[dsrc_count$time==9]
calendarHeat(dates = dsrc_count9$date, values = dsrc_count9$count, color = "g2r", varname = "DSRC(9AM)")
</code>
</pre>

<pre>
<code>
</code>
</pre>

<pre>
<code>
</code>
</pre>
