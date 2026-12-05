<script lang="ts">
  import { onMount } from 'svelte';
  import { getApi, postApi } from '$lib/netio';
  import * as m from '../../../lib/paraglide/messages.js';
  import { alerts } from "$lib/stores/alerts";
  import Icon from '$lib/Icon.svelte';
  import SetupForm from '../../../lib/dev/SetupForm.svelte';
  import SetupYaml from '../../../lib/dev/SetupYaml.svelte';
  import {site} from '$lib/stores/site';
  import { page } from '$app/state'
  import {modals} from '$lib/stores/modals';
  import { localizeHref, locales, getLocale } from "$lib/paraglide/runtime.js"
  import { goto } from '$app/navigation'
  import TimezoneSelect from '$lib/TimezoneSelect.svelte';
  import { themeMode, setThemeMode, type ThemeMode } from '$lib/stores/theme';

  const themeOptions: { key: ThemeMode; text: () => string }[] = [
    { key: 'light', text: () => m.theme_light() },
    { key: 'dark', text: () => m.theme_dark() },
    { key: 'system', text: () => m.theme_system() },
  ];

  let configView = $state<'form' | 'yaml'>('form');

  // 构建相关状态
  let activePage = $state('config');
  let buildEnvs: string[] = $state([]);
  let osMap = $state(new Map<string, string[]>());
  let selectedOS = $state('');
  let selectedArch = $state('');
  let isBuilding = $state(false);
  let buildOk = $state(false);
  let selectedLang = $state<string>(getLocale());

  // 时区相关状态

  onMount(() => {
    const tab = page.url.searchParams.get('tab');
    if(tab){
      activePage = tab
    }
  });

  $effect(() => {
    if (activePage === 'build') void loadBuildEnvs();
  });

  async function loadBuildEnvs() {
    const rsp = await getApi('/dev/build_envs');
    if(rsp.code != 200) {
      alerts.error(rsp.msg || 'load build envs failed');
      return;
    }
    buildEnvs = rsp.data ?? [];
    
    // 处理环境列表
    const tempMap = new Map<string, Set<string>>();
    buildEnvs.forEach(env => {
      const [os, arch] = env.split('/');
      if (!tempMap.has(os)) {
        tempMap.set(os, new Set());
      }
      tempMap.get(os)?.add(arch);
    });

    // 转换为最终的 Map
    osMap = new Map();
    tempMap.forEach((archSet, os) => {
      const archArray = Array.from(archSet);
      // 固定 amd64 和 arm64 在前面
      const sortedArch = [
        ...archArray.filter(arch => arch === 'amd64'),
        ...archArray.filter(arch => arch === 'arm64'),
        ...archArray.filter(arch => arch !== 'amd64' && arch !== 'arm64')
      ];
      osMap.set(os, sortedArch);
    });
  }

  let osList = $derived.by(() => {
    const keys = Array.from(osMap.keys());
    // 固定 linux, darwin, windows 在前面
    return [
      ...keys.filter(os => os === 'linux'),
      ...keys.filter(os => os === 'darwin'),
      ...keys.filter(os => os === 'windows'),
      ...keys.filter(os => !['linux', 'darwin', 'windows'].includes(os))
    ];
  })

  function getArchList(): string[] {
    if (!selectedOS) return [];
    return osMap.get(selectedOS) ?? [];
  }

  async function startBuild() {
    const path = downPath;
    if(!path)return ;
    const ok = await modals.confirm(m.confirm_build());
    if (!ok) return;
    
    isBuilding = true;
    try {
      const rsp = await postApi('/dev/build', {
        os: selectedOS,
        arch: selectedArch, path
      });
      
      if (rsp.code != 200) {
        alerts.error(rsp.msg || 'build failed');
        return;
      }
      buildOk = true;
      alerts.success(m.build_success());
    } finally {
      isBuilding = false;
    }
  }

  let downPath = $derived.by(() => {
    if (!selectedOS || !selectedArch) return;
    let path = `$/bot_${selectedOS}_${selectedArch}`;
    if(selectedOS === 'windows'){
      path = path +'.exe'
    }
    return path;
  })

  let downloadUrl = $derived.by(() => {
    const path = downPath;
    if(!path)return ;
    return `${$site.apiHost}/api/dev/download?path=${path}`;
  })

  function setActivePage(page: string) {
    activePage = page;
    if (page === 'config') configView = 'form';
  }

  async function switchLanguage(lang: (typeof locales)[number]) {
    if (lang === selectedLang) return;
    selectedLang = lang;
    const path = page.url.pathname || '/';
    await goto(localizeHref(path, {locale: lang}));
  }

</script>

<div class="container mx-auto max-w-[1500px] px-4 py-6">
  <!-- 顶部标题 -->
  <div class="flex justify-between items-center mb-6">
    <h1 class="text-2xl font-bold">{m.setting()}</h1>
  </div>

  <!-- 主体内容 -->
  <div class="flex flex-col gap-6 md:flex-row">
    <!-- 左侧菜单 -->
    <div class="md:w-48 md:shrink-0">
      <ul class="menu menu-horizontal w-full flex-wrap bg-base-200 rounded-box md:menu-vertical">
        <li>
          <button class:menu-active={activePage === 'config'}
            onclick={() => setActivePage('config')}>
            <Icon name="config" />{m.global_config()}
          </button>
        </li>
        <li>
          <button class:menu-active={activePage === 'build'}
            onclick={() => setActivePage('build')}>
            <Icon name="play" />{m.build()}
          </button>
        </li>
        <li>
          <button class:menu-active={activePage === 'language'}
            onclick={() => setActivePage('language')}>
            <Icon name="language" />{m.language()}
          </button>
        </li>
        <li>
          <button class:menu-active={activePage === 'timezone'}
            onclick={() => setActivePage('timezone')}>
            <Icon name="clock" />{m.timezone()}
          </button>
        </li>
        <li>
          <button class:menu-active={activePage === 'theme'}
            onclick={() => setActivePage('theme')}>
            <Icon name="theme" />{m.theme()}
          </button>
        </li>
      </ul>
    </div>

    <!-- 右侧内容 -->
    <div class="min-w-0 flex-1">
      {#if activePage === 'config'}
        <div class="mb-4 flex flex-wrap gap-2">
          <button type="button" class="btn btn-sm" class:btn-active={configView === 'form'}
            aria-pressed={configView === 'form'} onclick={() => configView = 'form'}>{m.setup_form()}</button>
          <button type="button" class="btn btn-sm" class:btn-active={configView === 'yaml'}
            aria-pressed={configView === 'yaml'} onclick={() => configView = 'yaml'}>{m.setup_yaml()}</button>
        </div>
        {#if configView === 'form'}
          <SetupForm />
        {:else}
          <SetupYaml />
        {/if}
      {:else if activePage === 'build'}
        <!-- 构建页面内容 -->
        <div class="space-y-6">
          <div class="alert">
            {m.build_desc()}
          </div>
          <!-- 操作系统选择 -->
          <div class="flex">
            <div class="w-[10rem]">
              <label class="label">
                <span class="label-text">{m.select_os()}</span>
              </label>
            </div>
            <div class="flex-1">
              <div class="flex flex-wrap gap-2">
                {#each osList as os}
                  <label class="label cursor-pointer">
                    <input type="radio" name="os" class="radio radio-primary"
                      checked={selectedOS === os}
                      onchange={() => {
                        selectedOS = os;
                        selectedArch = '';
                      }}
                    />
                    <span class="label-text ml-2">{os}</span>
                  </label>
                {/each}
              </div>
            </div>
          </div>

          <!-- 架构选择 -->
          {#if selectedOS}
            <div class="flex">
              <div class="w-[10rem]">
                <label class="label">
                  <span class="label-text">{m.select_arch()}</span>
                </label>
              </div>
              <div class="flex-1">
                <div class="flex flex-wrap gap-2">
                  {#each getArchList() as arch}
                    <label class="label cursor-pointer">
                      <input type="radio" name="arch" class="radio radio-primary"
                        checked={selectedArch === arch}
                        onchange={() => selectedArch = arch}
                      />
                      <span class="label-text ml-2">{arch}</span>
                    </label>
                  {/each}
                </div>
              </div>
            </div>
          {/if}

          <!-- 编译按钮 -->
          {#if selectedOS && selectedArch}
            <div class="flex">
              <div class="w-[10rem]"></div>
              <div class="flex-1">
                <button class="btn btn-primary"  class:loading={isBuilding} onclick={startBuild}>
                  {isBuilding ? m.compiling() : m.compile()}
                </button>
                {#if buildOk}
                  <a href={downloadUrl} class="btn btn-primary btn-outline" target="_blank" data-no-translate>
                    {m.download()}
                  </a>
                {/if}
              </div>
            </div>
          {/if}
        </div>
      {:else if activePage === 'language'}
        <!-- 语言设置页面 -->
        <div class="space-y-6">
          <!-- 语言选择 -->
          <div class="flex">
            <div class="w-[10rem]">
              <label class="label">
                <span class="label-text">{m.language()}</span>
              </label>
            </div>
            <div class="flex-1">
              <div class="flex flex-wrap gap-2">
                {#each locales as lang}
                  <label class="label cursor-pointer">
                    <input type="radio" name="lang" class="radio radio-primary"
                      checked={selectedLang === lang}
                      onchange={() => switchLanguage(lang)}
                    />
                    <span class="label-text ml-2">{lang}</span>
                  </label>
                {/each}
              </div>
            </div>
          </div>
        </div>
      {:else if activePage === 'theme'}
        <!-- 主题设置页面 -->
        <div class="space-y-6">
          <div class="flex">
            <div class="w-[10rem]">
              <label class="label">
                <span class="label-text">{m.theme()}</span>
              </label>
            </div>
            <div class="flex-1">
              <div class="flex flex-wrap gap-2">
                {#each themeOptions as option}
                  <label class="label cursor-pointer">
                    <input type="radio" name="theme" class="radio radio-primary"
                      checked={$themeMode === option.key}
                      onchange={() => setThemeMode(option.key)}
                    />
                    <span class="label-text ml-2">{option.text()}</span>
                  </label>
                {/each}
              </div>
            </div>
          </div>
        </div>
      {:else}
        <div class="space-y-6">
          <!-- 时区设置 -->
          <div class="flex">
            <div class="w-[10rem]">
              <label class="label">
                <span class="label-text">{m.timezone()}</span>
              </label>
            </div>
            <div class="flex-1">
              <TimezoneSelect onChange={() => alerts.success(m.save_success())}/>
            </div>
          </div>
        </div>
      {/if}
    </div>
  </div>
</div>
