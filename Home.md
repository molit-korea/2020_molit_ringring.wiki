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

![](https://user-images.githubusercontent.com/38639197/105325696-38f8e580-5c10-11eb-8e17-1987c010ff04.png)

9시 기준으로는 조금 다른 패턴을 보입니다. **2월말에서 3월초에 눈에 띄게 감소했으**며 시간이 지나면서 전년도와 비슷한 수준으로 증가했습니다. 7-8시는 출근시간대인 것을 감안할 때, 코로나 확진자 급증 이후 개인 이동 수단을 선호하게 되어 자가용 차를 타고 다니는 사람이 늘어난 것으로 예상해 볼 수 있습니다. 일반적으로 출근 시간은 9시까지이므로 **9시 이후 데이터는 유연근무제를 시행하는 회사에 출근**하거나, **휴가를 통해 놀러가는 차량**으로 볼 수 있습니다. 유연 근무제를 시행하는 회사의 경우 코로나 확진자가 급증하자 재택 근무를 시행했을 수 있고(유연근무제 근로자 10명 중 4명은 재택근무 택했다), 코로나 위험으로 외출을 자제하여 휴가를 통해 놀러가는 빈도 역시 줄어들었을 것이므로 이와 같은 결과가 나온 것이라 추측해볼 수 있습니다.

## 교통 카드 데이터 시각화

이번에는 대중 교통 이용량에는 어떤 변화가 생겼는지 살펴보겠습니다.
사용한 데이터는 교통수단별 이용량(DM_TFBY_USEV_SMY.dat) 파일입니다. ( CARD_0001.zip 파일에 있습니다.) image.png
해당 데이터를 통해 일별 대중교통 이용량을 파악할 수 있습니다.
시도, 시군구 코드와 교통수단 코드는 아래와 같습니다.

<pre>
<code>
dd_area = fread("C:/Users/USER/dataset/dacon/교통카드 대중교통 이용정보/DD_AREA.dat", sep='|', header = F, encoding = "UTF-8")
dw_tfcmn = fread("C:/Users/USER/dataset/dacon/교통카드 대중교통 이용정보/DW_TFCMN.dat", sep='|', header = F, encoding = "UTF-8")
</code>
</pre>


<pre>
<code>
dd_area
</code>
</pre>

![](https://user-images.githubusercontent.com/38639197/105325922-79f0fa00-5c10-11eb-823a-33627f839e6a.png)
![](https://user-images.githubusercontent.com/38639197/105325986-91c87e00-5c10-11eb-8c8b-4c55e47bf13a.png)

<pre>
<code>
dw_tfcmn
</code>
</pre>

![](https://user-images.githubusercontent.com/38639197/105326138-c4727680-5c10-11eb-975a-b7885feb65ce.png)

다음은 교통수단별 이용량 데이터입니다.

<pre>
<code>
dm_tf = fread("C:/Users/USER/dataset/dacon/교통카드 대중교통 이용정보/DM_TFBY_USEV_SMY.dat", sep='|', header = F)
head(dm_tf)
</code>
</pre>

![](https://user-images.githubusercontent.com/38639197/105326274-e66bf900-5c10-11eb-9379-6317d1fcd258.png)

변수명을 엑셀파일을 참고하여 변경해주고, DSRC 데이터와 마찬가지로 date 포맷을 변경해줍니다.
지역별로 일별 대중교통 이용량을 분석하기 위해 시도 코드와 운행 일자로 group by 하여 USE_CNT의 합을 계산합니다.

<pre>
<code>
colnames(dm_tf) =  c('OPRAT_DATE', 'SD_CD', 'SGG_CD', 'TFCMN_CD', 'USE_CNT')
dm_tf$OPRAT_DATE = as.Date(as.character(dm_tf$OPRAT_DATE), "%Y%m%d")
new_dm_tf = dm_tf[, sum(USE_CNT), by=c("OPRAT_DATE", "SD_CD")]
head(new_dm_tf)
</code>
</pre>

![](https://user-images.githubusercontent.com/38639197/105326866-93467600-5c11-11eb-8f53-ca5f79866fb2.png)

**서울특별시(시도코드 11)**의 대중교통 이용 패턴을 살펴보겠습니다.

<pre>
<code>
new_dm_tf_SEOUL = new_dm_tf[new_dm_tf$SD_CD == 11]
calendarHeat(dates = new_dm_tf_SEOUL$OPRAT_DATE, values = new_dm_tf_SEOUL$V1, color = "g2r", varname = "대중교통 이용 건수(서울특별시)")
</code>
</pre>

![](https://user-images.githubusercontent.com/38639197/105327327-1cf64380-5c12-11eb-89f0-7872fa87a7b3.png)


아직은 국내 확진자가 나오지 않은 1월 초와 비교했을 때, 첫 확진자가 발생한 1월 20일 이후에 1차적으로 대중교통 이용 수가 약간 감소한 것을 볼 수 있습니다. 이후 코로나 확진자가 가장 많이 나온 2월말에 대중교통 이용량이 눈에 띄게 감소하였습니다. 기업들이 재택근무를 시작하기도 하고, 불안함에 외출을 자제한 영향도 있겠지만, 타인과 밀집하여 이동할 수 밖에 없는 대중 교통의 특성이 반영된 것으로 보입니다. 확진자 추세가 안정화되는 4월 말부터 다시 조금씩 이용량이 증가하는 것도 확인할 수 있습니다.
**마스크 미착용시 대중교통 이용 불가 정책이 5월 26일에 시행 됐는데, 제공되는 데이터는 5월 말까지라 그 이후에 어떠한 변화가 있었는지도 볼 수 있었으면 좋았을 것 같습니다.** 모두가 마스크를 착용했을 때 감염율이 대폭 낮아지니 국민들이 조금이라도 더 안심하고 대중교통을 이용해서, 이용 수가 더 늘어나지 않았을까 조심스럽게 예측해 봅니다.(물론 당장 눈에 보이는 5월 26-31까지는 별다른 차이가 없지만요..)

이번에는 이동 수단별 이용량에 대해 패턴을 살펴보겠습니다.


<pre>
<code>
new_dm_tf2 = dm_tf[, sum(USE_CNT), by=c("OPRAT_DATE", "TFCMN_CD")]
head(new_dm_tf2)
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

<pre>
<code>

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
